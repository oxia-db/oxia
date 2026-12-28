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
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::{Duration, Instant};

use oxia_async::CancellationToken;
use oxia_coord_metadata::error::MetadataError;
use oxia_coord_metadata::{
    Document, DocumentKind, MemoryProvider, MemoryStore, Metadata, MetadataProvider, Outcome,
    Version, Versioned,
};
use oxia_error::Status;
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, DataServerIdentity, DataServerState,
    EnsembleChangeMetadata, NamespaceStatus, ShardMetadata, ShardStatus,
};
use oxia_proto::replication::{Feature, ServingStatus};
use tokio::sync::Notify;
use tracing::Level;
use tracing::subscriber::DefaultGuard;

use crate::feature::Features;
use crate::rpc::tests::{FakeDataServer, FakeDataServers, get_status_response, new_term_response};
use crate::shard::{ShardController, ShardOwner, ShardPeriods};

pub(crate) const NAMESPACE: &str = "default";

/// The shard of the tests.
pub(crate) const SHARD: i64 = 5;

pub(crate) type TestController = ShardController<FaultyProvider, FakeDataServers>;

/// A coordinator that leads, with the data servers that a test scripts, `s1` to `s6`.
pub(crate) struct Cluster {
    pub(crate) store: MemoryStore,
    pub(crate) metadata: Rc<Metadata<FaultyProvider>>,
    pub(crate) faults: Rc<Faults>,
    pub(crate) servers: Rc<FakeDataServers>,
    pub(crate) owner: Rc<FakeOwner>,
    pub(crate) periods: ShardPeriods,
    /// The output of a test that fails has the logs.
    _logs: DefaultGuard,
}

impl Cluster {
    /// The cluster whose status has [`SHARD`].
    pub(crate) async fn new(shard: ShardMetadata) -> Self {
        Self::with_shards([(SHARD, shard)]).await
    }

    pub(crate) async fn with_shards(
        shards: impl IntoIterator<Item = (i64, ShardMetadata)>,
    ) -> Self {
        let namespace = NamespaceStatus {
            replication_factor: 3,
            shards: shards.into_iter().collect(),
            ..Default::default()
        };
        let status = ClusterStatus {
            namespaces: [(NAMESPACE.to_owned(), namespace)].into(),
            instance_id: "instance".to_owned(),
            ..Default::default()
        };
        let config = ClusterConfiguration {
            servers: (1..=6).map(|i| server(&format!("s{i}"))).collect(),
            ..Default::default()
        };
        Self::with_documents(config, status).await
    }

    pub(crate) async fn with_documents(
        config: ClusterConfiguration,
        status: ClusterStatus,
    ) -> Self {
        let store = MemoryStore::new();
        let provider = MemoryProvider::new(&store, "operator");
        provider.store(&config, &Version::Missing).await.unwrap();
        provider.store(&status, &Version::Missing).await.unwrap();
        Self::lead(store, Rc::default()).await
    }

    /// The coordinator that leads the cluster of `store` next.
    async fn lead(store: MemoryStore, servers: Rc<FakeDataServers>) -> Self {
        let faults = Rc::new(Faults::default());
        let provider = FaultyProvider {
            provider: MemoryProvider::new(&store, "coordinator"),
            faults: Rc::clone(&faults),
        };
        let metadata = Metadata::new(CancellationToken::new(), provider, "coordinator");
        metadata.become_leader().await.unwrap();
        let logs = tracing_subscriber::fmt()
            .with_max_level(Level::DEBUG)
            .with_test_writer()
            .finish();
        Cluster {
            store,
            metadata,
            faults,
            servers,
            owner: Rc::default(),
            periods: ShardPeriods {
                periodic_tasks: Duration::from_secs(60),
                retry: Duration::from_millis(5),
                status_timeout: Duration::from_secs(3),
                catch_up: Duration::from_millis(1),
                fence_grace: Duration::from_millis(20),
                split: Duration::from_secs(300),
                split_round: Duration::from_secs(10),
            },
            _logs: tracing::subscriber::set_default(logs),
        }
    }

    /// Another coordinator, which takes the leadership of this one, with the same documents and data servers.
    pub(crate) async fn take_over(&self) -> Self {
        self.store.revoke_leadership();
        Self::lead(self.store.clone(), Rc::clone(&self.servers)).await
    }

    /// The controller of [`SHARD`].
    pub(crate) fn controller(&self) -> Rc<TestController> {
        self.controller_of(SHARD)
    }

    pub(crate) fn controller_of(&self, id: i64) -> Rc<TestController> {
        ShardController::new(
            CancellationToken::new(),
            self.periods,
            Rc::clone(&self.metadata),
            Rc::clone(&self.servers),
            Rc::clone(&self.owner) as Rc<dyn ShardOwner>,
            NAMESPACE,
            id,
        )
    }

    /// The controller of [`SHARD`], which has a leader: its members serve it as it is stored, and it starts
    /// without an election.
    pub(crate) async fn steady_controller(&self) -> Rc<TestController> {
        let shard = self.shard().await;
        for member in names(&shard.ensemble) {
            let is_leader = member == shard.leader.name_or_default();
            let status = if is_leader {
                ServingStatus::LEADER
            } else {
                ServingStatus::FOLLOWER
            };
            self.answers_status(member, shard.term, status, 0);
        }
        let controller = self.controller();
        for member in names(&shard.ensemble) {
            self.get(member).get_status.expect(SHARD, 0).await;
        }
        // The start, then the refresh that it asks for
        settled(&controller).await;
        settled(&controller).await;
        controller
    }

    pub(crate) fn get(&self, name: &str) -> Rc<FakeDataServer> {
        self.servers.get(&server(name))
    }

    /// `name` answers `NewTerm` with the head entry `offset` of `term`.
    pub(crate) fn fences(&self, name: &str, term: i64, offset: i64) {
        self.get(name)
            .new_term
            .answer(Ok(new_term_response(term, offset)));
    }

    /// `name` answers `NewTerm` as [`fences`](Self::fences), with features that it has enabled.
    pub(crate) fn fences_with(&self, name: &str, term: i64, offset: i64, enabled: &[Feature]) {
        let mut response = new_term_response(term, offset);
        response.features_enabled = features(enabled);
        self.get(name).new_term.answer(Ok(response));
    }

    /// `name` fails the next `NewTerm`.
    pub(crate) fn misses_fence(&self, name: &str) {
        self.get(name).new_term.answer(Err(unreachable()));
    }

    /// `name` leads the next term that it is told to.
    pub(crate) fn leads(&self, name: &str) {
        self.get(name).become_leader.answer(Ok(Default::default()));
    }

    /// `name` answers `GetStatus` as a follower that has committed the entry `offset`.
    pub(crate) fn follows(&self, name: &str, term: i64, offset: i64) {
        self.answers_status(name, term, ServingStatus::FOLLOWER, offset);
    }

    pub(crate) fn answers_status(&self, name: &str, term: i64, status: ServingStatus, offset: i64) {
        let status = get_status_response(term, status, offset, offset);
        self.get(name).get_status.answer(Ok(status));
    }

    /// `name` answers `GetStatus` as the leader, with the features that `term` pins.
    pub(crate) fn reports_features(&self, name: &str, term: i64, pinned: &[Feature]) {
        let mut status = get_status_response(term, ServingStatus::LEADER, 0, 0);
        status.term_features = oxia_proto::replication::TermFeatures {
            features: features(pinned),
            ..Default::default()
        }
        .into();
        self.get(name).get_status.answer(Ok(status));
    }

    /// Waits until each of `names` is asked for the term.
    pub(crate) async fn expect_fence(&self, names: &[&str], term: i64) {
        for name in names {
            self.get(name).new_term.expect(SHARD, term).await;
        }
    }

    /// Waits until each of `names` is asked for a term that pins `pinned`.
    pub(crate) async fn expect_fence_with(&self, names: &[&str], term: i64, pinned: &[Feature]) {
        for name in names {
            let request = self.get(name).new_term.expect(SHARD, term).await;
            assert_eq!(request.options.features, features(pinned), "{name}");
        }
    }

    /// Waits until `leader` is told to lead `term`, with `followers`.
    pub(crate) async fn expect_leader(&self, leader: &str, term: i64, followers: &[&str]) {
        let request = self.get(leader).become_leader.expect(SHARD, term).await;
        let followers: Vec<_> = followers.iter().map(|name| server(name).internal).collect();
        assert!(request.follower_maps.keys().eq(&followers), "{request:?}");
    }

    /// Whether `name` was asked for a term that the test hasn't taken.
    pub(crate) fn is_fenced(&self, name: &str) -> bool {
        !self.get(name).new_term.take_requests().is_empty()
    }

    /// [`SHARD`], as it is stored.
    pub(crate) async fn shard(&self) -> ShardMetadata {
        self.find(SHARD).await.expect("the shard is stored")
    }

    pub(crate) async fn find(&self, id: i64) -> Option<ShardMetadata> {
        // Not by the metadata, whose loads a test may fail
        let provider = MemoryProvider::new(&self.store, "test");
        let status = provider.load::<ClusterStatus>().await.unwrap().document;
        status.namespaces.get(NAMESPACE)?.shards.get(&id).cloned()
    }

    /// `name` fails its health checks from now on.
    pub(crate) fn set_unavailable(&self, name: &str) {
        let mut unavailable = self.owner.unavailable.borrow_mut();
        unavailable.insert(name.to_owned());
    }

    /// Changes [`SHARD`], as another part of the coordinator does.
    pub(crate) async fn change(&self, change: impl FnOnce(&mut ShardMetadata)) {
        let changed = self.metadata.patch_shard_status(NAMESPACE, SHARD, |shard| {
            change(shard);
            Outcome::Changed(())
        });
        changed.await.unwrap();
    }

    pub(crate) async fn set_state(&self, name: &str, state: DataServerState) {
        let changed = self.metadata.patch_data_server_status(name, |status| {
            status.state = state.into();
            Outcome::Changed(())
        });
        changed.await.unwrap();
    }

    /// Has the next `loads` of the status fail: a store that fails makes the metadata load it again.
    pub(crate) async fn fail_loads(&self, loads: usize) {
        self.faults.stores.set(1);
        let changed = self
            .metadata
            .patch_shard_status(NAMESPACE, SHARD, |_| Outcome::Changed(()));
        changed.await.unwrap_err();
        self.faults.loads.set(loads);
    }

    /// Waits until [`SHARD`] is as `condition` says.
    pub(crate) async fn wait_for(
        &self,
        condition: impl Fn(&ShardMetadata) -> bool,
    ) -> ShardMetadata {
        let start = Instant::now();
        loop {
            let shard = self.shard().await;
            if condition(&shard) {
                return shard;
            }
            assert!(start.elapsed() < Duration::from_secs(10), "{shard:?}");
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Waits until a leader is elected for `term`, and is `leader`.
    pub(crate) async fn wait_for_leader(&self, leader: &str, term: i64) -> ShardMetadata {
        let is_elected =
            |shard: &ShardMetadata| shard.term == term && shard.status == ShardStatus::SteadyState;
        let shard = self.wait_for(is_elected).await;
        assert_eq!(shard.leader.name_or_default(), leader);
        shard
    }
}

/// Waits until `condition` is true.
pub(crate) async fn eventually(condition: impl Fn() -> bool) {
    let start = Instant::now();
    while !condition() {
        assert!(start.elapsed() < Duration::from_secs(10), "it never comes");
        oxia_rt::sleep(Duration::from_millis(1)).await;
    }
}

/// Waits until the changes that have started have ended.
pub(crate) async fn settled(controller: &TestController) {
    // Their tasks ask for their turn first
    oxia_rt::yield_now().await;
    drop(controller.turn().await);
}

/// The owner of a controller. Its data servers support no feature, and are available, unless a test says so.
#[derive(Default)]
pub(crate) struct FakeOwner {
    features: RefCell<BTreeMap<String, Option<Features>>>,
    /// The data servers that fail their health checks.
    unavailable: RefCell<BTreeSet<String>>,
    pub(crate) elected: RefCell<Vec<i64>>,
    pub(crate) deleted: RefCell<Vec<i64>>,
    /// The shards that there were as a split ended.
    pub(crate) ended: RefCell<Vec<NamespaceStatus>>,
}

impl FakeOwner {
    pub(crate) fn supports(&self, name: &str, supported: &[Feature]) {
        let supported = Some(features(supported));
        self.features
            .borrow_mut()
            .insert(name.to_owned(), supported);
    }

    /// The coordinator has no data server of this name.
    pub(crate) fn lacks(&self, name: &str) {
        self.features.borrow_mut().insert(name.to_owned(), None);
    }
}

impl ShardOwner for FakeOwner {
    fn supported_features(&self, data_server: &str) -> Option<Features> {
        let supported = self.features.borrow().get(data_server).cloned();
        supported.unwrap_or_else(|| Some(Features::new()))
    }

    fn is_available(&self, data_server: &str) -> bool {
        !self.unavailable.borrow().contains(data_server)
    }

    fn leader_elected(&self, shard: i64) {
        self.elected.borrow_mut().push(shard);
    }

    fn split_ended(self: Rc<Self>, namespace: &str, status: &NamespaceStatus) {
        assert_eq!(namespace, NAMESPACE);
        self.ended.borrow_mut().push(status.clone());
    }

    fn shard_deleted(&self, shard: i64) {
        self.deleted.borrow_mut().push(shard);
    }
}

/// What a [`FaultyProvider`] does instead of its provider.
#[derive(Default)]
pub(crate) struct Faults {
    /// How many of the next loads fail.
    pub(crate) loads: Cell<usize>,
    /// How many of the next stores fail.
    pub(crate) stores: Cell<usize>,
    /// How many stores work before those that fail.
    pub(crate) stores_before: Cell<usize>,
    /// Whether a store that fails is applied all the same.
    pub(crate) is_applied: Cell<bool>,
    is_held: Cell<bool>,
    released: Notify,
    /// Whether the configuration that is stored can't be read any more.
    pub(crate) is_config_invalid: Cell<bool>,
    /// Whether the coordinator doesn't hear that it lost the leadership, as while it is paused.
    pub(crate) is_deaf: Cell<bool>,
}

impl Faults {
    /// Has the stores wait until they are [released](Self::release_stores).
    pub(crate) fn hold_stores(&self) {
        self.is_held.set(true);
    }

    pub(crate) fn release_stores(&self) {
        self.is_held.set(false);
        self.released.notify_waiters();
    }

    fn take(count: &Cell<usize>) -> bool {
        let left = count.get();
        count.set(left.saturating_sub(1));
        left > 0
    }
}

/// The documents in memory, whose loads and stores can be made to fail, or to wait.
pub(crate) struct FaultyProvider {
    provider: MemoryProvider,
    faults: Rc<Faults>,
}

impl MetadataProvider for FaultyProvider {
    async fn load<D: Document>(&self) -> Result<Versioned<D>, MetadataError> {
        if D::KIND == DocumentKind::Configuration && self.faults.is_config_invalid.get() {
            return Err(MetadataError::DocumentInvalid {
                kind: D::KIND,
                reason: "load failure".to_owned(),
            });
        }
        if D::KIND == DocumentKind::Status && Faults::take(&self.faults.loads) {
            return Err(MetadataError::ProviderFailed("load failure".to_owned()));
        }
        self.provider.load().await
    }

    async fn store<D: Document>(
        &self,
        document: &D,
        version: &Version,
    ) -> Result<Version, MetadataError> {
        let faults = &self.faults;
        while faults.is_held.get() {
            faults.released.notified().await;
        }
        let is_failing = !Faults::take(&faults.stores_before) && Faults::take(&faults.stores);
        if is_failing && !faults.is_applied.get() {
            return Err(MetadataError::ProviderFailed("store failure".to_owned()));
        }
        let stored = self.provider.store(document, version).await;
        if is_failing {
            return Err(MetadataError::ProviderFailed("lost answer".to_owned()));
        }
        stored
    }

    async fn config_changed(&self) {
        self.provider.config_changed().await;
    }

    async fn become_leader(&self) -> Result<(), MetadataError> {
        self.provider.become_leader().await
    }

    async fn leadership_lost(&self) {
        self.provider.leadership_lost().await;
        if self.faults.is_deaf.get() {
            std::future::pending::<()>().await;
        }
    }

    fn leader(&self) -> Option<String> {
        self.provider.leader()
    }

    async fn close(&self) {
        self.provider.close().await;
    }
}

pub(crate) fn unreachable() -> Status {
    Status::unavailable("unreachable")
}

pub(crate) fn features(features: &[Feature]) -> Features {
    features.iter().copied().map(Into::into).collect()
}

pub(crate) fn server(name: &str) -> DataServerIdentity {
    DataServerIdentity {
        name: Some(name.to_owned()),
        public: format!("{name}:9091"),
        internal: format!("{name}:8191"),
        ..Default::default()
    }
}

pub(crate) fn servers(names: &[&str]) -> Vec<DataServerIdentity> {
    names.iter().map(|name| server(name)).collect()
}

/// A shard in the term 1 that never had a leader.
pub(crate) fn new_shard(ensemble: &[&str]) -> ShardMetadata {
    ShardMetadata {
        term: 1,
        ensemble: servers(ensemble),
        ..Default::default()
    }
}

/// A shard that the first of `ensemble` leads in `term`, with which every member has caught up.
pub(crate) fn steady_shard(term: i64, ensemble: &[&str]) -> ShardMetadata {
    ShardMetadata {
        status: ShardStatus::SteadyState.into(),
        term,
        leader: server(ensemble[0]).into(),
        ensemble: servers(ensemble),
        ensemble_caught_up: true,
        ..Default::default()
    }
}

pub(crate) fn change(from: &str, to: &str) -> EnsembleChangeMetadata {
    EnsembleChangeMetadata {
        from: server(from).into(),
        to: server(to).into(),
        ..Default::default()
    }
}

/// The names of `servers`.
pub(crate) fn names(servers: &[DataServerIdentity]) -> Vec<&str> {
    servers
        .iter()
        .map(DataServerIdentity::name_or_default)
        .collect()
}
