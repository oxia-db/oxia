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

//! The documents in memory, which a test keeps from being read or stored.

use std::cell::Cell;
use std::rc::Rc;

use oxia_async::CancellationToken;
use oxia_coord_metadata::error::MetadataError;
use oxia_coord_metadata::{
    Document, DocumentKind, MemoryProvider, MemoryStore, Metadata, MetadataProvider, Version,
    Versioned,
};
use oxia_proto::io::oxia::proto::v1::ClusterConfiguration;
use tokio::sync::Notify;

use super::fixtures::NAME;

/// What the loads and the stores of the status meet.
#[derive(Default)]
pub(crate) struct Gate {
    /// How many loads have started.
    pub(crate) loads: Cell<usize>,
    /// Whether the loads fail, as on a document that isn't one.
    pub(crate) is_invalid: Cell<bool>,
    /// Whether the loads of the configuration fail the same way.
    pub(crate) is_config_invalid: Cell<bool>,
    /// Whether the stores fail.
    pub(crate) is_read_only: Cell<bool>,
    /// Whether the loads and the stores wait, until they are [released](Self::release).
    pub(crate) is_held: Cell<bool>,
    released: Notify,
}

impl Gate {
    pub(crate) fn release(&self) {
        self.is_held.set(false);
        self.released.notify_waiters();
    }

    async fn pass(&self) {
        if self.is_held.get() {
            self.released.notified().await;
        }
    }
}

pub(crate) struct GatedProvider {
    pub(crate) provider: MemoryProvider,
    pub(crate) gate: Rc<Gate>,
}

impl MetadataProvider for GatedProvider {
    async fn load<D: Document>(&self) -> Result<Versioned<D>, MetadataError> {
        if D::KIND == DocumentKind::Status {
            self.gate.loads.set(self.gate.loads.get() + 1);
            self.gate.pass().await;
            if self.gate.is_invalid.get() {
                return Err(MetadataError::DocumentInvalid {
                    kind: D::KIND,
                    reason: "a broken edit".to_owned(),
                });
            }
        }
        if D::KIND == DocumentKind::Configuration && self.gate.is_config_invalid.get() {
            return Err(MetadataError::DocumentInvalid {
                kind: D::KIND,
                reason: "a broken edit".to_owned(),
            });
        }
        self.provider.load().await
    }

    async fn store<D: Document>(
        &self,
        document: &D,
        version: &Version,
    ) -> Result<Version, MetadataError> {
        if D::KIND == DocumentKind::Status {
            self.gate.pass().await;
            if self.gate.is_read_only.get() {
                return Err(MetadataError::ProviderFailed("read-only".to_owned()));
            }
        }
        self.provider.store(document, version).await
    }

    async fn config_changed(&self) {
        self.provider.config_changed().await;
    }

    async fn become_leader(&self) -> Result<(), MetadataError> {
        self.provider.become_leader().await
    }

    async fn leadership_lost(&self) {
        self.provider.leadership_lost().await;
    }

    fn leader(&self) -> Option<String> {
        self.provider.leader()
    }

    async fn close(&self) {
        self.provider.close().await;
    }
}

/// The metadata of a coordinator that leads, with the documents `config` and an empty status.
pub(crate) async fn lead(config: &ClusterConfiguration) -> (Rc<Metadata<GatedProvider>>, Rc<Gate>) {
    let provider = MemoryProvider::new(&MemoryStore::new(), NAME);
    provider.store(config, &Version::Missing).await.unwrap();
    let gate = Rc::new(Gate::default());
    let provider = GatedProvider {
        provider,
        gate: Rc::clone(&gate),
    };
    let metadata = Metadata::new(CancellationToken::new(), provider, NAME);
    metadata.become_leader().await.unwrap();
    (metadata, gate)
}

/// The same, once the status can't be read any more, after a store that failed.
pub(crate) async fn lead_without_status(
    config: &ClusterConfiguration,
) -> Rc<Metadata<GatedProvider>> {
    let (metadata, gate) = lead(config).await;
    gate.is_invalid.set(true);
    gate.is_read_only.set(true);
    metadata.allocate_shard_ids(1).await.unwrap_err();
    metadata
}
