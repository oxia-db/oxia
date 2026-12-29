// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The provider itself.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use oxia_async::{CancellationToken, Tasks};
use oxia_metrics::{SyncGauge, Unit, new_sync_gauge};
use serde_json::{Value, json};
use tokio::sync::Notify;
use tracing::{info, warn};

use super::api_server::ApiServer;
use super::client::Client;
use super::config::KubernetesConfig;
use super::election::{ELECTION_TIMES, Election};
use super::watch::watch_config;
use crate::error::MetadataError;
use crate::{Document, DocumentKind, MetadataProvider, Version, Versioned};

#[cfg(test)]
#[path = "../test/kubernetes/provider.rs"]
mod tests;

/// The annotation of the status that says which leadership stored it, with a number that no other one has. The API
/// server keeps the version of a `ConfigMap` that a store doesn't change, so the first store of a leadership changes
/// this at least, for the stores of the last one to be outdated. Go knows nothing of it, and its next store removes it.
const LEADERSHIP_ANNOTATION: &str = "oxia-db.github.io/leadership";

/// Keeps the documents in two `ConfigMap`s, as Go's Kubernetes `Provider`. The coordinator that holds the
/// Lease named after the `ConfigMap` of the status leads.
///
/// A store writes the whole document, so it creates a `ConfigMap` again that was deleted since.
#[derive(Debug)]
pub struct KubernetesProvider {
    client: Rc<Client>,
    configuration: StoredDocument,
    status: StoredDocument,
    /// Notified once the configuration may have changed.
    config_changed: Rc<Notify>,
    /// The name of this coordinator.
    name: String,
    election: Rc<Election>,
    /// Cancelled while this coordinator doesn't lead.
    leadership: RefCell<CancellationToken>,
    /// Those that the status is stored with, null before this coordinator has led.
    status_annotations: RefCell<Value>,
    /// The watch of the configuration, and the renewal of the Lease while this coordinator leads.
    tasks: Tasks,
    status_size: SyncGauge,
}

/// Where a document is.
#[derive(Debug)]
struct StoredDocument {
    config_map: String,
    key: &'static str,
    /// Whether this provider loaded the document, or stored it.
    known: Cell<bool>,
}

impl KubernetesProvider {
    /// The provider of the coordinator `name`, on the thread that calls it. It watches the configuration
    /// from now on.
    ///
    /// # Errors
    ///
    /// The file of the authorities of `server` can't be read, or has none.
    pub fn try_new(
        ctx: CancellationToken,
        server: ApiServer,
        config: &KubernetesConfig,
        name: &str,
    ) -> Result<Self, MetadataError> {
        let client = Rc::new(Client::try_new(server, &config.namespace)?);
        let name = name.trim();
        let (tasks, config_changed) = (Tasks::new(ctx), Rc::new(Notify::new()));
        tasks.spawn(watch_config(
            tasks.ctx().clone(),
            Rc::clone(&client),
            config.config_name.clone(),
            Rc::clone(&config_changed),
        ));
        let leadership = CancellationToken::new();
        leadership.cancel();
        Ok(Self {
            election: Rc::new(Election::new(
                Rc::clone(&client),
                &config.status_name,
                name,
                ELECTION_TIMES,
            )),
            client,
            configuration: StoredDocument {
                config_map: config.config_name.clone(),
                key: "config.yaml",
                known: Cell::new(false),
            },
            status: StoredDocument {
                config_map: config.status_name.clone(),
                key: "status",
                known: Cell::new(false),
            },
            config_changed,
            name: name.to_owned(),
            leadership: RefCell::new(leadership),
            status_annotations: RefCell::default(),
            tasks,
            status_size: new_sync_gauge(
                "oxia_coordinator_metadata_size",
                "The size of the coordinator metadata",
                Unit::BYTES,
                &[],
            ),
        })
    }

    fn stored_document(&self, kind: DocumentKind) -> &StoredDocument {
        match kind {
            DocumentKind::Configuration => &self.configuration,
            DocumentKind::Status => &self.status,
        }
    }

    /// Keeps that there is a document of `kind`, of `size` bytes.
    fn document_known(&self, kind: DocumentKind, size: usize) {
        self.stored_document(kind).known.set(true);
        // Go has one gauge for both documents, which shows the status
        if kind == DocumentKind::Status {
            self.status_size.record(size.try_into().unwrap_or(i64::MAX));
        }
    }
}

impl MetadataProvider for KubernetesProvider {
    async fn load<D: Document>(&self) -> Result<Versioned<D>, MetadataError> {
        let stored = self.stored_document(D::KIND);
        let loaded = self.client.config_map(&stored.config_map).await?;
        let found = loaded.and_then(|mut config_map| {
            let yaml = config_map.data.remove(stored.key);
            if yaml.is_none() {
                let StoredDocument {
                    config_map, key, ..
                } = stored;
                warn!(config_map, key, "The ConfigMap is there without its key");
            }
            Some((yaml?, config_map.metadata.resource_version))
        });
        let Some((yaml, version)) = found else {
            // `kubectl replace --force` deletes the ConfigMap before it creates it again, and an edit may
            // remove its key
            if stored.known.get() {
                return Err(MetadataError::DocumentGone(D::KIND));
            }
            return Ok(Versioned {
                document: D::default(),
                version: Version::Missing,
            });
        };
        // One that can't be read isn't missing either
        self.document_known(D::KIND, yaml.len());
        Ok(Versioned {
            document: D::from_yaml(&yaml)?,
            version: Version::Stored(version),
        })
    }

    async fn store<D: Document>(
        &self,
        document: &D,
        version: &Version,
    ) -> Result<Version, MetadataError> {
        let StoredDocument {
            config_map, key, ..
        } = self.stored_document(D::KIND);
        let yaml = document.to_yaml()?;
        let annotations = match D::KIND {
            DocumentKind::Configuration => Value::Null,
            DocumentKind::Status => self.status_annotations.borrow().clone(),
        };
        let client = &self.client;
        let stored = match version {
            Version::Missing => {
                client
                    .create_config_map(config_map, &annotations, key, &yaml)
                    .await?
            }
            // An apply without a version replaces any document
            Version::Stored(version) if version.is_empty() => None,
            Version::Stored(version) => {
                client
                    .apply_config_map(config_map, version, &annotations, key, &yaml)
                    .await?
            }
        };
        let version = stored.ok_or(MetadataError::VersionOutdated(D::KIND))?;
        self.document_known(D::KIND, yaml.len());
        Ok(Version::Stored(version))
    }

    async fn config_changed(&self) {
        self.config_changed.notified().await;
    }

    async fn become_leader(&self) -> Result<(), MetadataError> {
        if self.name.is_empty() {
            return Err(MetadataError::ProviderFailed(
                "the coordinator needs a name to lead".to_owned(),
            ));
        }
        if !self.leadership.borrow().is_cancelled() {
            return Ok(());
        }
        let ctx = self.tasks.ctx();
        self.election.acquire_lease(ctx).await?;
        if ctx.is_cancelled() {
            // The close didn't wait for it
            self.election.release().await;
            return Err(MetadataError::Closed);
        }
        info!(name = self.name, "The coordinator leads");
        let number = getrandom::u64().expect("the system gives random numbers");
        let leadership = format!("{}/{number:016x}", self.name);
        self.status_annotations
            .replace(json!({ LEADERSHIP_ANNOTATION: leadership }));
        let leadership = CancellationToken::new();
        self.leadership.replace(leadership.clone());
        let (election, ctx) = (Rc::clone(&self.election), ctx.clone());
        self.tasks.spawn(async move {
            election.renew_lease(&ctx).await;
            leadership.cancel();
        });
        Ok(())
    }

    async fn leadership_lost(&self) {
        let leadership = self.leadership.borrow().clone();
        leadership.cancelled().await;
    }

    fn leader(&self) -> Option<String> {
        let holder = self.election.holder()?;
        // The Lease may still have the name of this coordinator, which lost it or was started again
        let leads = holder != self.name || !self.leadership.borrow().is_cancelled();
        leads.then_some(holder)
    }

    async fn close(&self) {
        self.tasks.close().await;
        info!(name = self.name, "The metadata provider is closed");
    }
}
