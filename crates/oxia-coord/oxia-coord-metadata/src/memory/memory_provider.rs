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

//! What a coordinator has of the documents in memory.

use std::cell::{Cell, RefCell};

use oxia_async::CancellationToken;

use super::MemoryStore;
use super::memory_store::Leader;
use crate::error::MetadataError;
use crate::{Document, DocumentKind, MetadataProvider, Version, Versioned};

#[cfg(test)]
#[path = "../test/memory/memory_provider.rs"]
mod tests;

/// The documents of a [`MemoryStore`], for one coordinator, as `provider/memory` in Go, whose documents end
/// with their coordinator.
///
/// The first coordinator to ask leads, until it closes, or the store takes the leadership away.
#[derive(Debug)]
pub struct MemoryProvider {
    store: MemoryStore,
    /// The name of the coordinator.
    name: String,
    /// The version of the configuration that [`config_changed`](MetadataProvider::config_changed) returned
    /// for.
    seen: Cell<u64>,
    /// Cancelled once this coordinator doesn't lead, as before it leads.
    lost: RefCell<CancellationToken>,
    closed: CancellationToken,
}

impl MemoryProvider {
    /// The documents of `store`, for the coordinator `name`.
    #[must_use]
    pub fn new(store: &MemoryStore, name: &str) -> Self {
        let lost = CancellationToken::new();
        lost.cancel();
        let seen = store.lock().document(DocumentKind::Configuration).version;
        MemoryProvider {
            store: store.clone(),
            name: name.to_owned(),
            seen: Cell::new(seen),
            lost: RefCell::new(lost),
            closed: CancellationToken::new(),
        }
    }

    fn give_up_leadership(&self) {
        // Another one may lead by now: this one was told before
        let lost = self.lost.borrow();
        let leader = self.store.lock().leader.take_if(|_| !lost.is_cancelled());
        self.store.free_leadership(leader);
    }
}

impl MetadataProvider for MemoryProvider {
    async fn load<D: Document>(&self) -> Result<Versioned<D>, MetadataError> {
        let (yaml, version) = {
            let mut stored = self.store.lock();
            let stored = stored.document(D::KIND);
            (stored.yaml.clone(), stored.version)
        };
        if version == 0 {
            return Ok(Versioned {
                document: D::default(),
                version: Version::Missing,
            });
        }
        Ok(Versioned {
            document: D::from_yaml(&yaml)?,
            version: Version::Stored(version.to_string()),
        })
    }

    async fn store<D: Document>(
        &self,
        document: &D,
        version: &Version,
    ) -> Result<Version, MetadataError> {
        let yaml = document.to_yaml()?;
        let next = {
            let mut stored = self.store.lock();
            let stored = stored.document(D::KIND);
            let is_current = match version {
                Version::Missing => stored.version == 0,
                Version::Stored(version) => {
                    stored.version != 0 && *version == stored.version.to_string()
                }
            };
            if !is_current {
                return Err(MetadataError::VersionOutdated(D::KIND));
            }
            stored.yaml = yaml;
            stored.version += 1;
            stored.version
        };
        if D::KIND == DocumentKind::Configuration {
            self.store.0.configuration_changed.notify_waiters();
        }
        Ok(Version::Stored(next.to_string()))
    }

    async fn config_changed(&self) {
        loop {
            // It hears of every change from here on, before it waits too
            let changed = self.store.0.configuration_changed.notified();
            let version = {
                let mut stored = self.store.lock();
                stored.document(DocumentKind::Configuration).version
            };
            if self.seen.replace(version) != version {
                return;
            }
            changed.await;
        }
    }

    async fn become_leader(&self) -> Result<(), MetadataError> {
        if !self.lost.borrow().is_cancelled() {
            return Ok(());
        }
        let leadership = tokio::select! {
            biased;
            () = self.closed.cancelled() => return Err(MetadataError::Closed),
            leadership = self.store.0.leadership.acquire() => leadership,
        };
        // Whoever ends the leadership gives it back
        leadership.map_err(|_| MetadataError::Closed)?.forget();
        let lost = CancellationToken::new();
        self.lost.replace(lost.clone());
        self.store.lock().leader = Some(Leader {
            name: self.name.clone(),
            lost,
        });
        Ok(())
    }

    async fn leadership_lost(&self) {
        let lost = self.lost.borrow().clone();
        lost.cancelled().await;
    }

    fn leader(&self) -> Option<String> {
        let stored = self.store.lock();
        stored.leader.as_ref().map(|leader| leader.name.clone())
    }

    async fn close(&self) {
        self.closed.cancel();
        self.give_up_leadership();
    }
}

/// As the process of a coordinator that dies without a close.
impl Drop for MemoryProvider {
    fn drop(&mut self) {
        self.give_up_leadership();
    }
}
