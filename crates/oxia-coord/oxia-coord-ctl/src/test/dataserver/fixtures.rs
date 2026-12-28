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
use std::time::Duration;

use oxia_async::{CancellationToken, Publisher, watch};
use oxia_coord_metadata::{MemoryProvider, MemoryStore, Metadata};
use oxia_proto::io::oxia::proto::v1::{
    DataServerIdentity, DataServerState, NamespaceStatus, ShardAssignments, ShardMetadata,
};
use tracing::Level;
use tracing::subscriber::DefaultGuard;

use crate::dataserver::{DataServerController, DataServerListener, HealthCheckPolicy};
use crate::rpc::tests::{FakeDataServer, FakeDataServers};

/// How long a test waits for what is to come.
const TIMEOUT: Duration = Duration::from_secs(10);

/// One whose probes are fast.
pub(crate) const POLICY: HealthCheckPolicy = HealthCheckPolicy {
    interval: Duration::from_millis(5),
    timeout: Duration::from_secs(5),
    failure_threshold: 3,
    retry_interval: Duration::from_millis(5),
};

/// What a controller told its owner.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Event {
    Unavailable(String),
    MaybeRestarted(String),
    FeaturesDiscovered(String),
    Drained(String),
}

#[derive(Default)]
struct Owner {
    events: RefCell<Vec<Event>>,
    /// How often the data server failed while it was unavailable. It is told for each check, so it isn't an event.
    failures: Cell<usize>,
}

impl DataServerListener for Owner {
    fn became_unavailable(&self, name: &str) {
        let event = Event::Unavailable(name.to_owned());
        self.events.borrow_mut().push(event);
    }

    fn keeps_failing(&self, _name: &str) {
        self.failures.set(self.failures.get() + 1);
    }

    fn maybe_restarted(&self, name: &str) {
        let event = Event::MaybeRestarted(name.to_owned());
        self.events.borrow_mut().push(event);
    }

    fn features_discovered(&self, name: &str) {
        let event = Event::FeaturesDiscovered(name.to_owned());
        self.events.borrow_mut().push(event);
    }

    fn became_drained(&self, name: &str) {
        let event = Event::Drained(name.to_owned());
        self.events.borrow_mut().push(event);
    }
}

pub(crate) type Controller = DataServerController<MemoryProvider, FakeDataServers>;

/// A scripted data server, and what its controller works with.
pub(crate) struct Fixture {
    pub(crate) identity: DataServerIdentity,
    pub(crate) server: Rc<FakeDataServer>,
    pub(crate) store: MemoryStore,
    pub(crate) metadata: Rc<Metadata<MemoryProvider>>,
    pub(crate) assignments: Publisher<Rc<ShardAssignments>>,
    servers: Rc<FakeDataServers>,
    owner: Rc<Owner>,
    /// The output of a test that fails has the logs.
    _logs: DefaultGuard,
}

impl Fixture {
    /// A data server that is healthy, and metadata that this coordinator leads. There are no assignments
    /// yet.
    pub(crate) async fn new() -> Self {
        Self::of(identity("my-server")).await
    }

    /// The same, with the data server `identity`.
    pub(crate) async fn of(identity: DataServerIdentity) -> Self {
        let logs = tracing_subscriber::fmt()
            .with_max_level(Level::DEBUG)
            .with_test_writer()
            .finish();
        let servers = Rc::new(FakeDataServers::default());
        let store = MemoryStore::new();
        let provider = MemoryProvider::new(&store, "coordinator-0");
        let metadata = Metadata::new(CancellationToken::new(), provider, "coordinator-0");
        metadata.become_leader().await.unwrap();
        Fixture {
            server: servers.get(&identity),
            identity,
            store,
            metadata,
            assignments: watch().0,
            servers,
            owner: Rc::default(),
            _logs: tracing::subscriber::set_default(logs),
        }
    }

    /// Starts the controller of the data server.
    pub(crate) fn start(&self, policy: HealthCheckPolicy) -> Rc<Controller> {
        DataServerController::new(
            CancellationToken::new(),
            self.identity.clone(),
            "test-instance".to_owned(),
            Rc::clone(&self.metadata),
            Rc::clone(&self.servers),
            self.assignments.watch(),
            Rc::clone(&self.owner) as Rc<dyn DataServerListener>,
            policy,
        )
    }

    /// Starts the controller of the data server, and waits until the data server is available and its
    /// first probe and its watch came. What it told its owner until then is taken.
    pub(crate) async fn start_available(&self, policy: HealthCheckPolicy) -> Rc<Controller> {
        let controller = self.start(policy);
        let health = &self.server.health;
        eventually(|| controller.is_available() && health.checks() > 0 && health.watches() > 0)
            .await;
        assert_eq!(self.events(), [self.discovered()]);
        controller
    }

    /// What the controller told its owner since the last call.
    pub(crate) fn events(&self) -> Vec<Event> {
        self.owner.events.take()
    }

    /// How often the controller told its owner that the data server keeps failing.
    pub(crate) fn failures(&self) -> usize {
        self.owner.failures.get()
    }

    /// Waits for what the controller tells its owner next.
    pub(crate) async fn event(&self) -> Event {
        eventually(|| !self.owner.events.borrow().is_empty()).await;
        self.owner.events.borrow_mut().remove(0)
    }

    pub(crate) fn unavailable(&self) -> Event {
        Event::Unavailable(self.identity.name_or_default().to_owned())
    }

    pub(crate) fn maybe_restarted(&self) -> Event {
        Event::MaybeRestarted(self.identity.name_or_default().to_owned())
    }

    pub(crate) fn discovered(&self) -> Event {
        Event::FeaturesDiscovered(self.identity.name_or_default().to_owned())
    }

    pub(crate) fn drained(&self) -> Event {
        Event::Drained(self.identity.name_or_default().to_owned())
    }

    /// Stores `shard` as the shard 0 of the namespace `default`.
    pub(crate) async fn store_shard(&self, shard: ShardMetadata) {
        let namespace = NamespaceStatus {
            shards: [(0, shard)].into(),
            ..Default::default()
        };
        let created = self.metadata.create_namespace_status("default", namespace);
        created.await.unwrap();
    }

    /// The state of the data server that is stored.
    pub(crate) async fn stored_state(&self) -> DataServerState {
        let status = self.metadata.status().await.unwrap();
        let stored = status.data_servers.get(self.identity.name_or_default());
        stored.map_or(DataServerState::Unspecified, |stored| {
            stored.state.as_known().unwrap()
        })
    }
}

/// A data server that has no name but its internal address.
pub(crate) fn identity(host: &str) -> DataServerIdentity {
    DataServerIdentity {
        public: format!("{host}:9190"),
        internal: format!("{host}:8190"),
        ..Default::default()
    }
}

/// Waits until `condition` is true.
pub(crate) async fn eventually(condition: impl Fn() -> bool) {
    let met = async {
        while !condition() {
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
    };
    let met = oxia_rt::timeout(TIMEOUT, met).await;
    met.expect("the condition is never met");
}

/// Closes `controller`, whose workers all end: nothing else has it afterwards.
pub(crate) async fn closes(controller: Rc<Controller>) {
    let closed = oxia_rt::timeout(TIMEOUT, controller.close()).await;
    closed.expect("the controller doesn't close");
    assert_eq!(Rc::strong_count(&controller), 1);
}
