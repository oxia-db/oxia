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
use std::time::{Duration, Instant};

use oxia_error::coordinator_leader;
use oxia_metadata::error::MetadataError;
use oxia_metadata::{Document, DocumentKind, MemoryProvider, MemoryStore, Version, Versioned};
use oxia_proto::io::oxia::proto::v1::{ClusterConfiguration, ClusterStatus};
use oxia_rt::{JoinHandle, spawn};
use tokio::sync::Notify;

use super::*;
use crate::rpc::tests::FakeDataServers;
use crate::tests::fixtures::{NAME, coordinator, data_servers};

const OTHER: &str = "coordinator-1";

/// While the status can't be read, the coordinator keeps the leadership, which nobody else could use, and
/// leads as soon as someone repairs it.
#[compio::test]
async fn test_lead_waits_until_the_status_can_be_read() {
    let coordinator = Fixture::new().await;
    coordinator.documents.is_invalid.set(true);
    let lead = coordinator.lead();

    eventually(|| coordinator.documents.loads.get() > 1).await;
    assert_eq!(coordinator.refusal().await, ProtocolError::NotInitialized);
    let leader = coordinator.leadership.metadata.leader();
    assert_eq!(leader.as_deref(), Some(NAME));
    assert_eq!(coordinator.led.borrow().len(), 0);

    coordinator.documents.is_invalid.set(false);
    eventually(|| coordinator.leads()).await;
    coordinator.ctx.cancel();
    lead.await.unwrap();
}

/// A leadership that is lost while the documents are loaded starts nothing, and the next one does.
#[compio::test]
async fn test_leadership_lost_while_the_documents_are_loaded() {
    let coordinator = Fixture::new().await;
    coordinator.documents.is_held.set(true);
    let lead = coordinator.lead();
    eventually(|| coordinator.documents.loads.get() == 1).await;

    coordinator.store.revoke_leadership();
    let other = MemoryProvider::new(&coordinator.store, OTHER);
    other.become_leader().await.unwrap();
    coordinator.documents.release();
    let refusal = coordinator.leadership.cluster().await.unwrap_err();
    assert_eq!(
        coordinator_leader(&refusal).as_deref(),
        Some("coordinator-1.example.com:6651")
    );
    // It waits for its turn, and has started nothing
    oxia_rt::sleep(Duration::from_millis(20)).await;
    assert_eq!(coordinator.led.borrow().len(), 0);

    other.close().await;
    eventually(|| coordinator.leads()).await;
    assert_eq!(*coordinator.led.borrow(), ["cluster-a"]);
    coordinator.ctx.cancel();
    lead.await.unwrap();
}

/// A coordinator that loses the leadership sends the admins to the next one, and leads again after it, once
/// nothing runs any more of what it ran before.
#[compio::test]
async fn test_lead_again_after_a_lost_leadership() {
    let coordinator = Fixture::new().await;
    let lead = coordinator.lead();
    eventually(|| coordinator.leads()).await;
    let first = coordinator.leadership.cluster().await.unwrap();
    eventually(|| !first.data_server_statuses().is_empty()).await;
    coordinator.former.replace(Some(Rc::clone(&first)));

    let other = MemoryProvider::new(&coordinator.store, OTHER);
    coordinator.store.revoke_leadership();
    other.become_leader().await.unwrap();
    eventually(|| !coordinator.leads()).await;
    assert_eq!(coordinator.refusal().await, ProtocolError::NodeIsNotLeader);

    other.close().await;
    eventually(|| coordinator.leads()).await;
    // `former` was closed by the time that the second one was made
    assert_eq!(*coordinator.led.borrow(), ["cluster-a", "cluster-a"]);
    let second = coordinator.leadership.cluster().await.unwrap();
    assert!(!Rc::ptr_eq(&first, &second));
    coordinator.ctx.cancel();
    lead.await.unwrap();
}

/// The end of its context has a coordinator give up its leadership, and a standby stop its wait.
#[compio::test]
async fn test_lead_ends_with_its_context() {
    let leader = Fixture::new().await;
    let leading = leader.lead();
    eventually(|| leader.leads()).await;
    let standby = Fixture::on(&leader.store);
    let waiting = standby.lead();
    oxia_rt::sleep(Duration::from_millis(5)).await;

    standby.ctx.cancel();
    waiting.await.unwrap();
    assert!(leader.leads());

    leader.ctx.cancel();
    leading.await.unwrap();
    assert!(!leader.leads());
    let next = MemoryProvider::new(&leader.store, OTHER);
    assert_eq!(next.leader(), None);
    next.become_leader().await.unwrap();
}

type Former = Rc<RefCell<Option<Rc<Cluster<GatedProvider, FakeDataServers>>>>>;

/// A coordinator whose status a test can keep from being read, without its ports.
struct Fixture {
    ctx: CancellationToken,
    store: MemoryStore,
    documents: Rc<Gate>,
    leadership: Rc<Leadership<GatedProvider, FakeDataServers>>,
    /// The instance ids of the clusters that it has led.
    led: Rc<RefCell<Vec<String>>>,
    /// The cluster that must have closed before it leads again.
    former: Former,
}

impl Fixture {
    async fn new() -> Self {
        let store = MemoryStore::new();
        let documents = MemoryProvider::new(&store, "test");
        let config = ClusterConfiguration {
            coordinators: vec![coordinator(NAME), coordinator(OTHER)],
            ..data_servers(1)
        };
        let status = ClusterStatus {
            instance_id: "cluster-a".to_owned(),
            ..Default::default()
        };
        documents.store(&config, &Version::Missing).await.unwrap();
        documents.store(&status, &Version::Missing).await.unwrap();
        Self::on(&store)
    }

    /// Another coordinator, on the documents of `store`.
    fn on(store: &MemoryStore) -> Self {
        let ctx = CancellationToken::new();
        let documents = Rc::new(Gate::default());
        let provider = GatedProvider {
            provider: MemoryProvider::new(store, NAME),
            gate: Rc::clone(&documents),
        };
        let metadata = Metadata::new(ctx.child_token(), provider, NAME);
        let led: Rc<RefCell<Vec<String>>> = Rc::default();
        let former = Former::default();
        let (leads, closed) = (Rc::clone(&led), Rc::clone(&former));
        let new_provider = move |instance_id| {
            if let Some(former) = &*closed.borrow() {
                assert!(former.data_server_statuses().is_empty());
            }
            leads.borrow_mut().push(instance_id);
            FakeDataServers::default()
        };
        Fixture {
            leadership: Rc::new(Leadership::new(NAME, metadata, new_provider)),
            store: store.clone(),
            ctx,
            documents,
            led,
            former,
        }
    }

    fn lead(&self) -> JoinHandle<()> {
        spawn(Rc::clone(&self.leadership).lead(self.ctx.clone()))
    }

    fn leads(&self) -> bool {
        self.leadership.cluster.borrow().is_some()
    }

    async fn refusal(&self) -> ProtocolError {
        let refusal = self.leadership.cluster().await.unwrap_err();
        ProtocolError::from_status(&refusal).unwrap()
    }
}

/// What the loads of the status meet.
#[derive(Default)]
struct Gate {
    /// How many have started.
    loads: Cell<usize>,
    is_invalid: Cell<bool>,
    is_held: Cell<bool>,
    released: Notify,
}

impl Gate {
    fn release(&self) {
        self.is_held.set(false);
        self.released.notify_waiters();
    }
}

struct GatedProvider {
    provider: MemoryProvider,
    gate: Rc<Gate>,
}

impl MetadataProvider for GatedProvider {
    async fn load<D: Document>(&self) -> Result<Versioned<D>, MetadataError> {
        if D::KIND == DocumentKind::Status {
            self.gate.loads.set(self.gate.loads.get() + 1);
            if self.gate.is_held.get() {
                self.gate.released.notified().await;
            }
            if self.gate.is_invalid.get() {
                return Err(MetadataError::DocumentInvalid {
                    kind: D::KIND,
                    reason: "a broken edit".to_owned(),
                });
            }
        }
        self.provider.load().await
    }

    async fn store<D: Document>(
        &self,
        document: &D,
        version: &Version,
    ) -> Result<Version, MetadataError> {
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

/// Waits until `condition` is true.
async fn eventually(condition: impl Fn() -> bool) {
    let start = Instant::now();
    while !condition() {
        assert!(start.elapsed() < Duration::from_secs(10), "it never comes");
        oxia_rt::sleep(Duration::from_millis(1)).await;
    }
}
