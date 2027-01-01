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

use std::cell::Cell;
use std::collections::BTreeMap;
use std::ops::Deref;
use std::rc::Rc;
use std::time::{Duration, Instant};

use oxia_async::{CancellationToken, Watch};
use oxia_coord_metadata::error::MetadataError;
use oxia_coord_metadata::{
    Document, DocumentKind, MemoryProvider, MemoryStore, Metadata, MetadataProvider, Version,
    Versioned,
};
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, DataServerIdentity, DataServerMetadata, DataServerState,
    DataServerStatus, HashRange, LoadBalancer, Namespace, NamespaceStatus, ShardAssignments,
    ShardMetadata, ShardStatus,
};
use oxia_proto::replication::{ServingStatus, ShardStats};
use tracing::Level;
use tracing::subscriber::DefaultGuard;

use crate::cluster::{Cluster, ClusterPeriods};
use crate::dataserver::{DataServerController, HealthCheckPolicy};
use crate::rpc::tests::{FakeDataServer, FakeDataServers, get_status_response, new_term_response};
use crate::shard::{ShardController, ShardPeriods};

/// How long a test waits for what is to come.
const TIMEOUT: Duration = Duration::from_secs(10);

/// How many calls of each method a data server that [serves](Fixture::serve) answers.
const ANSWERS: usize = 500;

const PERIODS: ClusterPeriods = ClusterPeriods {
    shard: ShardPeriods {
        periodic_tasks: Duration::from_secs(60),
        retry: Duration::from_millis(5),
        status_timeout: Duration::from_millis(100),
        catch_up: Duration::from_millis(1),
        fence_grace: Duration::from_millis(20),
        split: Duration::from_secs(300),
        split_round: Duration::from_secs(10),
    },
    health_check: HealthCheckPolicy {
        interval: Duration::from_millis(5),
        timeout: Duration::from_secs(5),
        failure_threshold: 3,
        retry_interval: Duration::from_millis(5),
    },
    retry: Duration::from_millis(5),
    stable: Duration::from_secs(300),
};

/// The documents of a cluster and its data servers, whichever coordinator leads.
pub struct Fixture {
    pub store: MemoryStore,
    pub faults: Rc<Faults>,
    pub servers: Rc<FakeDataServers>,
    /// Those of the next cluster that starts.
    pub periods: ClusterPeriods,
    /// The output of a test that fails has the logs.
    _logs: DefaultGuard,
}

impl Fixture {
    /// The cluster that has these documents. Its data servers answer nothing but the checks of their health,
    /// the handshakes and the assignments, unless they [serve](Self::serve).
    pub async fn new(config: ClusterConfiguration, status: ClusterStatus) -> Self {
        let logs = tracing_subscriber::fmt()
            .with_max_level(Level::DEBUG)
            .with_test_writer()
            .finish();
        let fixture = Fixture {
            store: MemoryStore::new(),
            faults: Rc::default(),
            servers: Rc::default(),
            periods: PERIODS,
            _logs: tracing::subscriber::set_default(logs),
        };
        let operator = MemoryProvider::new(&fixture.store, "operator");
        operator.store(&config, &Version::Missing).await.unwrap();
        operator.store(&status, &Version::Missing).await.unwrap();
        fixture
    }

    /// The same, whose data servers `names` serve.
    pub async fn serving(
        names: &[&str],
        config: ClusterConfiguration,
        status: ClusterStatus,
    ) -> Self {
        let fixture = Self::new(config, status).await;
        for name in names {
            fixture.serve(name);
        }
        fixture
    }

    pub fn server(&self, name: &str) -> Rc<FakeDataServer> {
        self.servers.get(&server(name))
    }

    /// Has the data server `name` answer every call for a shard: it takes each term, and leads or follows as it
    /// is told, with all the entries that there are.
    pub fn serve(&self, name: &str) {
        self.serve_with(name, 0, &ShardStats::default());
    }

    /// The same, with logs that end with the entry `head`, and shards of these `stats`.
    pub fn serve_with(&self, name: &str, head: i64, stats: &ShardStats) {
        let server = self.server(name);
        for _ in 0..ANSWERS {
            server.new_term.answer(Ok(new_term_response(0, head)));
            server.become_leader.answer(Ok(Default::default()));
            server.add_follower.answer(Ok(Default::default()));
            let mut status = get_status_response(0, ServingStatus::FOLLOWER, 0, 0);
            status.shard_stats = stats.clone().into();
            server.get_status.answer(Ok(status));
            server.delete_shard.answer(Ok(Default::default()));
        }
    }

    /// The metadata of a coordinator that doesn't lead yet, and knows the configuration.
    pub async fn standby(&self, name: &str) -> Rc<Metadata<FaultyProvider>> {
        self.standby_with(name, &self.faults).await
    }

    /// The same, with other faults than those of the others.
    pub async fn standby_with(
        &self,
        name: &str,
        faults: &Rc<Faults>,
    ) -> Rc<Metadata<FaultyProvider>> {
        let provider = FaultyProvider {
            provider: MemoryProvider::new(&self.store, name),
            faults: Rc::clone(faults),
        };
        let metadata = Metadata::new(CancellationToken::new(), provider, name);
        metadata.config().await.unwrap();
        metadata
    }

    /// The cluster of a coordinator that leads.
    pub async fn lead(&self) -> Leader {
        let metadata = self.standby("coordinator-0").await;
        self.take_over(metadata).await
    }

    /// The cluster of a coordinator that takes over while the configuration can't be read: only its controllers
    /// start.
    pub async fn lead_without_config(&self) -> Leader {
        let metadata = self.standby("coordinator-0").await;
        self.faults.is_config_broken.set(true);
        self.take_over(metadata).await
    }

    /// The cluster of the coordinator of `metadata`, once it leads.
    pub async fn take_over(&self, metadata: Rc<Metadata<FaultyProvider>>) -> Leader {
        metadata.become_leader().await.unwrap();
        self.start(metadata)
    }

    /// The cluster of the coordinator of `metadata`, which leads.
    pub fn start(&self, metadata: Rc<Metadata<FaultyProvider>>) -> Leader {
        let cluster = Cluster::new(
            CancellationToken::new(),
            self.periods,
            Rc::clone(&metadata),
            Rc::clone(&self.servers),
        );
        Leader { metadata, cluster }
    }

    /// Changes the configuration, as an operator does.
    pub async fn edit(&self, change: impl FnOnce(&mut ClusterConfiguration)) {
        let operator = MemoryProvider::new(&self.store, "operator");
        let mut stored = operator.load::<ClusterConfiguration>().await.unwrap();
        change(&mut stored.document);
        let edited = operator.store(&stored.document, &stored.version);
        edited.await.unwrap();
    }

    /// The status that is stored.
    pub async fn status(&self) -> ClusterStatus {
        // Not by the metadata, whose loads a test may fail
        let provider = MemoryProvider::new(&self.store, "test");
        provider.load().await.unwrap().document
    }

    /// Waits until the status that is stored is as `condition` says.
    pub async fn wait_for(&self, condition: impl Fn(&ClusterStatus) -> bool) -> ClusterStatus {
        let start = Instant::now();
        loop {
            let status = self.status().await;
            if condition(&status) {
                return status;
            }
            assert!(start.elapsed() < TIMEOUT, "it never comes: {status:?}");
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
    }
}

/// The cluster of the coordinator that leads.
pub struct Leader {
    pub metadata: Rc<Metadata<FaultyProvider>>,
    pub cluster: Rc<Cluster<FaultyProvider, FakeDataServers>>,
}

impl Deref for Leader {
    type Target = Rc<Cluster<FaultyProvider, FakeDataServers>>;

    fn deref(&self) -> &Self::Target {
        &self.cluster
    }
}

impl Leader {
    /// The state of each data server that has a controller.
    pub fn states(&self) -> Vec<(String, DataServerState)> {
        let statuses = self.cluster.data_server_statuses().into_iter();
        let states = statuses.map(|(name, status)| (name, status.state.as_known().unwrap()));
        states.collect()
    }

    /// The shards that have a controller.
    pub fn shard_ids(&self) -> Vec<i64> {
        self.cluster.shards.borrow().keys().copied().collect()
    }

    /// Whether the data servers `names` answer the coordinator.
    pub fn are_available(&self, names: &[&str]) -> bool {
        let data_servers = self.cluster.data_servers.borrow();
        names
            .iter()
            .all(|name| data_servers.get(*name).is_some_and(|c| c.is_available()))
    }

    /// The assignments that the data servers get, from the last one on.
    pub fn assignments(&self) -> Watch<Rc<ShardAssignments>> {
        self.cluster.assignments.watch()
    }

    /// The controller of the data server `name`.
    pub fn data_server(
        &self,
        name: &str,
    ) -> Rc<DataServerController<FaultyProvider, FakeDataServers>> {
        Rc::clone(&self.cluster.data_servers.borrow()[name])
    }

    /// The controllers of the shards, by id.
    pub fn shard_controllers(
        &self,
    ) -> BTreeMap<i64, Rc<ShardController<FaultyProvider, FakeDataServers>>> {
        self.cluster.shards.borrow().clone()
    }

    /// Closes the cluster, whose controllers and workers all end: nothing else has it afterwards.
    pub async fn close(self) {
        let closed = oxia_rt::timeout(TIMEOUT, self.cluster.close()).await;
        closed.expect("the cluster doesn't close");
        assert_eq!(Rc::strong_count(&self.cluster), 1);
        self.metadata.close().await;
    }
}

/// What a [`FaultyProvider`] does instead of its provider.
#[derive(Default)]
pub struct Faults {
    /// Whether the configuration can't be read, as after an edit with a typo.
    pub is_config_broken: Cell<bool>,
    /// How many of the next loads of the status fail.
    pub status_loads: Cell<usize>,
    /// How many of the next stores of the status fail.
    pub status_stores: Cell<usize>,
    /// How many stores of the status work before those that fail.
    pub stores_before: Cell<usize>,
    /// Whether a store that fails is applied all the same.
    pub is_applied: Cell<bool>,
    /// How many stores of the status have come.
    pub stores: Cell<usize>,
}

fn take(count: &Cell<usize>) -> bool {
    let left = count.get();
    count.set(left.saturating_sub(1));
    left > 0
}

/// The documents in memory, whose loads and stores can be made to fail.
pub struct FaultyProvider {
    provider: MemoryProvider,
    faults: Rc<Faults>,
}

impl MetadataProvider for FaultyProvider {
    async fn load<D: Document>(&self) -> Result<Versioned<D>, MetadataError> {
        if D::KIND == DocumentKind::Configuration && self.faults.is_config_broken.get() {
            return Err(MetadataError::DocumentInvalid {
                kind: D::KIND,
                reason: "typo".to_owned(),
            });
        }
        if D::KIND == DocumentKind::Status && take(&self.faults.status_loads) {
            return Err(MetadataError::ProviderFailed("load failure".to_owned()));
        }
        self.provider.load().await
    }

    async fn store<D: Document>(
        &self,
        document: &D,
        version: &Version,
    ) -> Result<Version, MetadataError> {
        if D::KIND == DocumentKind::Configuration {
            return self.provider.store(document, version).await;
        }
        let faults = &self.faults;
        faults.stores.set(faults.stores.get() + 1);
        let is_failing = !take(&faults.stores_before) && take(&faults.status_stores);
        if !is_failing || faults.is_applied.get() {
            let stored = self.provider.store(document, version).await;
            if !is_failing {
                return stored;
            }
        }
        Err(MetadataError::ProviderFailed("store failure".to_owned()))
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

/// Waits until `condition` is true.
pub async fn eventually(condition: impl Fn() -> bool) {
    let start = Instant::now();
    while !condition() {
        assert!(start.elapsed() < TIMEOUT, "it never comes");
        oxia_rt::sleep(Duration::from_millis(1)).await;
    }
}

/// The next assignments that `published` hears of.
pub async fn next(published: &mut Watch<Rc<ShardAssignments>>) -> Rc<ShardAssignments> {
    let next = oxia_rt::timeout(TIMEOUT, published.next()).await;
    next.expect("no assignments are published")
}

/// Lets the workers do what they can meanwhile.
pub async fn settle() {
    oxia_rt::sleep(Duration::from_millis(50)).await;
}

pub fn server(name: &str) -> DataServerIdentity {
    DataServerIdentity {
        name: Some(name.to_owned()),
        public: format!("{name}:9091"),
        internal: format!("{name}:8191"),
        ..Default::default()
    }
}

pub fn servers(names: &[&str]) -> Vec<DataServerIdentity> {
    names.iter().map(|name| server(name)).collect()
}

/// The configuration that has these data servers and namespaces. The rounds of the rebalancing only follow its
/// changes: the next one after the interval is far away.
pub fn config(names: &[&str], namespaces: &[Namespace]) -> ClusterConfiguration {
    ClusterConfiguration {
        servers: servers(names),
        namespaces: namespaces.to_vec(),
        load_balancer: load_balancer("1h").into(),
        ..Default::default()
    }
}

pub fn load_balancer(schedule_interval: &str) -> LoadBalancer {
    LoadBalancer {
        schedule_interval: schedule_interval.to_owned(),
        ..Default::default()
    }
}

pub fn namespace(name: &str, shards: u32, replication_factor: u32) -> Namespace {
    Namespace {
        name: name.to_owned(),
        initial_shard_count: shards,
        replication_factor,
        ..Default::default()
    }
}

pub fn zone(name: &str) -> DataServerMetadata {
    DataServerMetadata {
        labels: [("zone".to_owned(), name.to_owned())].into(),
        ..Default::default()
    }
}

/// The status that has these namespaces. The next shard has the id 10.
pub fn status(namespaces: &[(&str, &[(i64, ShardMetadata)])]) -> ClusterStatus {
    let namespaces = namespaces.iter().map(|(name, shards)| {
        let namespace = NamespaceStatus {
            replication_factor: 1,
            shards: shards.iter().cloned().collect(),
            ..Default::default()
        };
        ((*name).to_owned(), namespace)
    });
    ClusterStatus {
        namespaces: namespaces.collect(),
        shard_id_generator: 10,
        instance_id: "instance".to_owned(),
        ..Default::default()
    }
}

/// A shard that the first of `ensemble` leads, with which every member has caught up.
pub fn shard(ensemble: &[&str]) -> ShardMetadata {
    ShardMetadata {
        status: ShardStatus::SteadyState.into(),
        term: 1,
        leader: server(ensemble[0]).into(),
        ensemble: servers(ensemble),
        ensemble_caught_up: true,
        int32_hash_range: HashRange {
            min: 0,
            max: u32::MAX,
            ..Default::default()
        }
        .into(),
        ..Default::default()
    }
}

/// `status`, which has these data servers too.
pub fn with_data_servers(
    mut status: ClusterStatus,
    data_servers: &[(&str, DataServerState)],
) -> ClusterStatus {
    for (name, state) in data_servers {
        let data_server = DataServerStatus {
            state: (*state).into(),
            ..Default::default()
        };
        status.data_servers.insert((*name).to_owned(), data_server);
    }
    status
}

/// The states of the data servers of `status`.
pub fn stored_states(status: &ClusterStatus) -> Vec<(&str, DataServerState)> {
    let data_servers = status.data_servers.iter();
    let states = data_servers.map(|(name, of)| (&**name, of.state.as_known().unwrap()));
    states.collect()
}

/// The names of `servers`.
pub fn names(servers: &[DataServerIdentity]) -> Vec<&str> {
    servers
        .iter()
        .map(DataServerIdentity::name_or_default)
        .collect()
}

/// `status`, with each data server of `config` that it lacks stored as running, with the metadata that `config`
/// gives it: what the reconciler stores of a configuration whose data servers all join, which a test of
/// oxia-coord-reconciler checks.
pub fn with_configured_data_servers(
    mut status: ClusterStatus,
    config: &ClusterConfiguration,
) -> ClusterStatus {
    for data_server in config.data_servers() {
        let name = data_server.identity.name_or_default().to_owned();
        status
            .data_servers
            .entry(name)
            .or_insert_with(|| DataServerStatus {
                state: DataServerState::DATA_SERVER_STATE_RUNNING.into(),
                metadata: data_server.metadata.clone(),
                ..Default::default()
            });
    }
    status
}
