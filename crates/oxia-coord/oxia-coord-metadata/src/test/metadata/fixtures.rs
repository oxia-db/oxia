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

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use oxia_async::CancellationToken;
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, DataServer, DataServerIdentity, Namespace,
    NamespaceStatus, ShardMetadata,
};
use tokio::sync::Notify;

use crate::error::MetadataError;
use crate::{
    Document, DocumentKind, MemoryProvider, MemoryStore, Metadata, MetadataProvider, Version,
    Versioned,
};

/// What a [`FakeProvider`] does instead of its provider, and what it counts.
#[derive(Default)]
pub(crate) struct Faults {
    /// The loads of this document fail with this.
    pub(crate) load: RefCell<Option<(DocumentKind, MetadataError)>>,
    /// The next stores fail with this.
    pub(crate) store: RefCell<Option<MetadataError>>,
    /// A store that fails is applied all the same.
    pub(crate) is_applied: Cell<bool>,
    /// The stores wait until they are released.
    is_held: Cell<bool>,
    released: Notify,
    /// Called before each load.
    pub(crate) before_load: RefCell<Option<Box<dyn Fn()>>>,
    pub(crate) status_loads: Cell<usize>,
    pub(crate) config_loads: Cell<usize>,
    /// Those that started, of both documents.
    pub(crate) stores: Cell<usize>,
}

impl Faults {
    /// Has the loads of a document fail.
    pub(crate) fn fail_loads(&self, kind: DocumentKind) {
        let error = MetadataError::ProviderFailed("load failure".to_owned());
        self.load.replace(Some((kind, error)));
    }

    /// Has the stores fail.
    pub(crate) fn fail_stores(&self) {
        let error = MetadataError::ProviderFailed("store failure".to_owned());
        self.store.replace(Some(error));
    }

    /// Has the stores wait from here on.
    pub(crate) fn hold_stores(&self) {
        self.is_held.set(true);
    }

    pub(crate) fn release_stores(&self) {
        self.is_held.set(false);
        self.released.notify_waiters();
    }
}

/// A provider whose loads and stores can be made to fail, or to wait.
pub(crate) struct FakeProvider {
    provider: MemoryProvider,
    faults: Rc<Faults>,
}

impl MetadataProvider for FakeProvider {
    async fn load<D: Document>(&self) -> Result<Versioned<D>, MetadataError> {
        let loads = match D::KIND {
            DocumentKind::Configuration => &self.faults.config_loads,
            DocumentKind::Status => &self.faults.status_loads,
        };
        loads.set(loads.get() + 1);
        if let Some(before_load) = &*self.faults.before_load.borrow() {
            before_load();
        }
        if let Some((kind, error)) = &*self.faults.load.borrow()
            && *kind == D::KIND
        {
            return Err(error.clone());
        }
        let loaded = self.provider.load().await;
        // The answer comes later, as over the network
        oxia_rt::yield_now().await;
        loaded
    }

    async fn store<D: Document>(
        &self,
        document: &D,
        version: &Version,
    ) -> Result<Version, MetadataError> {
        self.faults.stores.set(self.faults.stores.get() + 1);
        while self.faults.is_held.get() {
            self.faults.released.notified().await;
        }
        let error = self.faults.store.borrow().clone();
        match error {
            Some(error) if !self.faults.is_applied.get() => Err(error),
            Some(error) => {
                self.provider.store(document, version).await?;
                Err(error)
            }
            None => self.provider.store(document, version).await,
        }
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

/// Lets the tasks do all that they can.
pub(crate) async fn settle() {
    for _ in 0..20 {
        oxia_rt::yield_now().await;
    }
}

/// The metadata of a coordinator that doesn't lead, on the documents of `store`.
pub(crate) fn standby(store: &MemoryStore) -> (Rc<Metadata<FakeProvider>>, Rc<Faults>) {
    let faults = Rc::new(Faults::default());
    let provider = FakeProvider {
        provider: MemoryProvider::new(store, "coordinator-0"),
        faults: Rc::clone(&faults),
    };
    let metadata = Metadata::new(CancellationToken::new(), provider, "coordinator-0");
    (metadata, faults)
}

/// The metadata of a coordinator that leads, on the documents of `store`. Nothing is counted yet.
pub(crate) async fn leader(store: &MemoryStore) -> (Rc<Metadata<FakeProvider>>, Rc<Faults>) {
    let (metadata, faults) = standby(store);
    metadata.become_leader().await.unwrap();
    faults.status_loads.set(0);
    faults.config_loads.set(0);
    faults.stores.set(0);
    (metadata, faults)
}

/// A store that has `config` and `status`, by another coordinator.
pub(crate) async fn store_with(
    config: Option<ClusterConfiguration>,
    status: Option<ClusterStatus>,
) -> MemoryStore {
    let store = MemoryStore::new();
    if let Some(config) = config {
        put(&store, &config).await;
    }
    if let Some(status) = status {
        put(&store, &status).await;
    }
    store
}

/// Stores `document` in place of what is there, as an operator does.
pub(crate) async fn put<D: Document>(store: &MemoryStore, document: &D) {
    let version = stored::<D>(store).await.version;
    let operator = MemoryProvider::new(store, "operator");
    operator.store(document, &version).await.unwrap();
}

pub(crate) async fn stored<D: Document>(store: &MemoryStore) -> Versioned<D> {
    MemoryProvider::new(store, "operator").load().await.unwrap()
}

/// The data servers s1 and s2, and the namespace `default`.
pub(crate) fn config() -> ClusterConfiguration {
    ClusterConfiguration {
        namespaces: vec![namespace("default")],
        servers: vec![identity("s1"), identity("s2")],
        ..Default::default()
    }
}

pub(crate) fn namespace(name: &str) -> Namespace {
    Namespace {
        name: name.to_owned(),
        replication_factor: 1,
        initial_shard_count: 1,
        ..Default::default()
    }
}

pub(crate) fn identity(name: &str) -> DataServerIdentity {
    DataServerIdentity {
        name: Some(name.to_owned()),
        public: format!("{name}:6648"),
        internal: format!("{name}:6649"),
        ..Default::default()
    }
}

pub(crate) fn data_server(name: &str) -> DataServer {
    DataServer {
        identity: identity(name).into(),
        ..Default::default()
    }
}

/// A cluster with the namespace `default`, whose shard 0 is in the term 1.
pub(crate) fn status() -> ClusterStatus {
    ClusterStatus {
        namespaces: [("default".to_owned(), namespace_status(&[0]))].into(),
        instance_id: "instance".to_owned(),
        ..Default::default()
    }
}

/// The status of a namespace with these shards, in the term 1.
pub(crate) fn namespace_status(shards: &[i64]) -> NamespaceStatus {
    let shards = shards.iter().map(|&id| {
        let shard = ShardMetadata {
            term: 1,
            ..Default::default()
        };
        (id, shard)
    });
    NamespaceStatus {
        replication_factor: 3,
        shards: shards.collect(),
        ..Default::default()
    }
}
