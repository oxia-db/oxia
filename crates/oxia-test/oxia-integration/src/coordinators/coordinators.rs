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

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use compio_sim::machine;
use oxia_coord_config::Config;
use oxia_coord_ctl::rpc::GrpcCoordinationProvider;
use oxia_coord_metadata::{Document, MemoryProvider, MemoryStore, MetadataProvider};
use oxia_coord_server::Coordinator;
use oxia_coord_server::error::ServerError;
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, Coordinator as CoordinatorIdentity, DataServerIdentity,
    Namespace,
};

use super::checks::{check_calls, check_statuses, last_terms};
use super::data_servers::RecordedCalls;
use super::documents::RemoteDocuments;
use super::record::Record;
use crate::Cluster;
use crate::host::Host;

#[cfg(test)]
#[path = "../test/coordinators/coordinators.rs"]
mod tests;

const PUBLIC_PORT: u16 = 6651;

const INTERNAL_PORT: u16 = 6649;

/// The real coordinators of a [`Cluster`], each a process of its own on a machine of its own. They share the
/// cluster configuration, which a test changes as an operator does ([`configure`](Self::configure)), and the
/// cluster status, and one of them leads at a time.
///
/// They reach these documents over a network, as with Kubernetes. Each step that changes the cluster is recorded, for the
/// [`check`](Self::check) of a scenario.
pub struct Coordinators<'c> {
    pub(super) cluster: &'c Cluster,
    hosts: Vec<Host<ServerError>>,
    store: MemoryStore,
    /// Changes the documents from the outside, and never leads.
    operator: MemoryProvider,
    record: Arc<Record>,
}

impl<'c> Coordinators<'c> {
    /// `count` stopped coordinators, with the configuration of `cluster` that has its data servers, and no
    /// namespace yet.
    ///
    /// # Panics
    ///
    /// Outside a simulation of compio-sim's.
    pub async fn new(cluster: &'c Cluster, count: usize) -> Self {
        let datacenter = machine::add_datacenter();
        let hosts = (0..count).map(|i| Host::new(name(i), datacenter));
        let store = MemoryStore::new();
        let coordinators = Coordinators {
            cluster,
            hosts: hosts.collect(),
            operator: MemoryProvider::new(&store, "operator"),
            store,
            record: Record::new(count),
        };
        let data_servers = (0..cluster.len()).map(|i| coordinators.data_server(i));
        let hosts = coordinators.hosts.iter();
        let identities = hosts.enumerate().map(|(i, host)| CoordinatorIdentity {
            name: name(i),
            public_address: host.address(PUBLIC_PORT),
            ..CoordinatorIdentity::default()
        });
        let config = ClusterConfiguration {
            servers: data_servers.collect(),
            coordinators: identities.collect(),
            ..ClusterConfiguration::default()
        };
        coordinators.configure(|stored| *stored = config).await;
        coordinators
    }

    /// Data server `i` of the cluster, as the configuration has it.
    #[must_use]
    pub fn data_server(&self, i: usize) -> DataServerIdentity {
        DataServerIdentity {
            name: Some(self.cluster.machine(i).name()),
            public: self.cluster.public_address(i),
            internal: self.cluster.internal_address(i),
            ..DataServerIdentity::default()
        }
    }

    /// The number of the data server `server` of the cluster.
    ///
    /// # Panics
    ///
    /// The cluster has no such one.
    #[must_use]
    pub fn number(&self, server: &DataServerIdentity) -> usize {
        let mut servers = 0..self.cluster.len();
        let number = servers.find(|i| self.cluster.machine(*i).name() == server.name_or_default());
        number.expect("a data server of the cluster")
    }

    /// Starts coordinator `i`, as a new process on its machine, and waits until its ports answer, whether it
    /// leads or not.
    ///
    /// # Panics
    ///
    /// It runs already, or can't start.
    pub async fn start(&self, i: usize) {
        let mut config = Config::default();
        config.metadata.name = name(i);
        "memory".clone_into(&mut config.metadata.provider_name);
        config.server.public.bind_address = format!(":{PUBLIC_PORT}");
        config.server.internal.bind_address = format!(":{INTERNAL_PORT}");
        // They are the process's, which has every server of the simulation
        config.observability.metric.enabled = Some(false);
        let (store, record) = (self.store.clone(), Arc::clone(&self.record));
        let calls_record = Arc::clone(&self.record);
        let ports = [PUBLIC_PORT, INTERNAL_PORT];
        let started = self.hosts[i].start(NonZeroUsize::MIN, ports, |ctx| {
            Coordinator::with_providers(
                ctx,
                config,
                move |_, config| {
                    let documents = MemoryProvider::new(&store, &config.name);
                    Ok(RemoteDocuments::new(i, Arc::clone(&record), documents))
                },
                move |tls, instance_id| {
                    let calls = GrpcCoordinationProvider::new(tls, instance_id);
                    RecordedCalls::new(i, Arc::clone(&calls_record), calls)
                },
            )
        });
        started.await.expect("a coordinator starts");
    }

    /// Starts every coordinator.
    ///
    /// # Panics
    ///
    /// As [`start`](Self::start).
    pub async fn start_all(&self) {
        for i in 0..self.hosts.len() {
            self.start(i).await;
        }
    }

    /// Closes coordinator `i`, as its process does on a signal, if it runs. It gives up its leadership.
    pub async fn close(&self, i: usize) {
        self.hosts[i].close().await;
    }

    /// Closes every coordinator that runs, one after the other.
    pub async fn close_all(&self) {
        for i in 0..self.hosts.len() {
            self.close(i).await;
        }
    }

    /// The coordinator that leads, if one does.
    #[must_use]
    pub fn leader(&self) -> Option<usize> {
        let leader = self.operator.leader()?;
        (0..self.hosts.len()).find(|i| name(*i) == leader)
    }

    /// Waits until a coordinator leads by a later lease than the `last` one, and returns it: the first one after 0.
    ///
    /// # Errors
    ///
    /// None does within `limit`.
    pub async fn wait_leader(&self, last: usize, limit: Duration) -> Result<usize, String> {
        let leads = self
            .record
            .wait(|state| state.leases > last && self.leader().is_some());
        let leads = oxia_rt::timeout(limit, leads).await;
        leads.map_err(|_| format!("no coordinator takes over within {limit:?}"))?;
        let leader = self.leader();
        leader.ok_or_else(|| "the coordinator lost its lease at once".to_owned())
    }

    /// The configuration that is stored.
    ///
    /// # Panics
    ///
    /// Nothing can be wrong with it, but for a bug.
    pub async fn config(&self) -> ClusterConfiguration {
        self.stored().await
    }

    /// The status that is stored.
    ///
    /// # Panics
    ///
    /// As [`config`](Self::config).
    pub async fn status(&self) -> ClusterStatus {
        self.stored().await
    }

    async fn stored<D: Document>(&self) -> D {
        let loaded = self.operator.load().await;
        loaded
            .expect("a document that a coordinator stored")
            .document
    }

    /// Makes `change` on the configuration that is stored, as an operator that edits it does. Nothing checks it.
    ///
    /// # Panics
    ///
    /// As [`config`](Self::config).
    pub async fn configure(&self, change: impl FnOnce(&mut ClusterConfiguration)) {
        // Nothing waits between the two: no coordinator changes it meanwhile
        let loaded = self.operator.load::<ClusterConfiguration>().await;
        let mut loaded = loaded.expect("a configuration");
        change(&mut loaded.document);
        let stored = self.operator.store(&loaded.document, &loaded.version).await;
        stored.expect("nobody else changed it");
    }

    /// Makes `change` on the status that is stored, as a coordinator does that nobody knows of, such as one of Go that
    /// hasn't heard that it lost the leadership: it loads the status right before.
    ///
    /// # Panics
    ///
    /// As [`config`](Self::config).
    pub async fn change_status(&self, change: impl FnOnce(&mut ClusterStatus)) {
        let loaded = self.operator.load::<ClusterStatus>().await;
        let mut loaded = loaded.expect("a status");
        change(&mut loaded.document);
        let stored = self.operator.store(&loaded.document, &loaded.version).await;
        stored.expect("nobody else changed it");
        self.record
            .change(|state| state.statuses.push(loaded.document));
    }

    /// Waits until the status that is stored is as `is` asks.
    ///
    /// # Errors
    ///
    /// `what` it waited for, which didn't come within `limit`.
    pub async fn wait_status(
        &self,
        limit: Duration,
        what: &str,
        is: impl Fn(&ClusterStatus) -> bool,
    ) -> Result<(), String> {
        let changed = self
            .record
            .wait(|state| state.statuses.last().is_some_and(&is));
        let changed = oxia_rt::timeout(limit, changed).await;
        changed.map_err(|_| format!("{what}: not within {limit:?}"))
    }

    /// What the coordinators did wrong at any time: two leaders, or two coordinators, in one term of a shard, a
    /// term or a state that goes back, a shard that comes back, or an ensemble that loses two members at once.
    #[must_use]
    pub fn check(&self) -> Vec<String> {
        let state = self.record.lock();
        let last_terms = last_terms(&state.statuses);
        let mut failures = check_calls(&state.calls, &last_terms);
        failures.extend(check_statuses(&state.statuses));
        failures
    }
}

impl std::fmt::Debug for Coordinators<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let running: Vec<_> = self.hosts.iter().map(Host::is_running).collect();
        f.debug_struct("Coordinators")
            .field("running", &running)
            .field("leader", &self.leader())
            .finish_non_exhaustive()
    }
}

/// The namespace `name` of a configuration, of `shards` shards of `replicas` replicas each.
#[must_use]
pub fn namespace(name: &str, shards: u32, replicas: u32) -> Namespace {
    Namespace {
        name: name.to_owned(),
        initial_shard_count: shards,
        replication_factor: replicas,
        ..Namespace::default()
    }
}

fn name(i: usize) -> String {
    format!("coordinator-{i}")
}
