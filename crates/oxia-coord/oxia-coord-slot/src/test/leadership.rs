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

use std::time::Duration;

use oxia_coord_ctl::rpc::tests::FakeDataServers;
use oxia_coord_metadata::MemoryProvider;
use oxia_error::coordinator_leader;
use oxia_proto::io::oxia::proto::v1::{ClusterConfiguration, ClusterStatus};
use oxia_rt::{JoinHandle, spawn};

use super::*;
use crate::tests::fixtures::{self, NAME, coordinator, data_servers, eventually};
use crate::tests::gated_provider::{Gate, GatedProvider};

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

/// A coordinator that never had a configuration that can be read leaves the leadership to the others, which may
/// have the last good one, and leads once someone repairs it.
#[compio::test]
async fn test_lead_waits_for_a_configuration_without_the_leadership() {
    let coordinator = Fixture::new().await;
    coordinator.documents.is_config_invalid.set(true);
    let lead = coordinator.lead();
    // It tries more than once meanwhile
    oxia_rt::sleep(Duration::from_millis(300)).await;
    assert_eq!(coordinator.leadership.metadata.leader(), None);
    let other = MemoryProvider::new(&coordinator.shared.store, OTHER);
    other.become_leader().await.unwrap();
    other.close().await;

    coordinator.documents.is_config_invalid.set(false);
    let repaired: ClusterConfiguration = coordinator.shared.stored().await;
    coordinator.shared.put(&repaired).await;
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

    coordinator.shared.store.revoke_leadership();
    let other = MemoryProvider::new(&coordinator.shared.store, OTHER);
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

    let other = MemoryProvider::new(&coordinator.shared.store, OTHER);
    coordinator.shared.store.revoke_leadership();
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

/// Someone else stores the status while the coordinator leads, such as one of Go that hasn't heard that it lost the
/// leadership. The next change finds it out: the coordinator goes on with another cluster, from what is there, and
/// keeps the leadership. The more often it happens, the longer it waits.
#[compio::test]
async fn test_lead_again_after_a_status_that_someone_else_stored() {
    let coordinator = Fixture::new().await;
    let lead = coordinator.lead();
    let mut last = Instant::now();
    let mut waits = Vec::new();
    for number in 1..=6 {
        eventually(|| coordinator.leads()).await;
        waits.push(last.elapsed());
        let cluster = coordinator.leadership.cluster().await.unwrap();
        coordinator.former.replace(Some(cluster));
        let mut status: ClusterStatus = coordinator.shared.stored().await;
        status.shard_id_generator = 10 * number;
        coordinator.shared.put(&status).await;

        let metadata = &coordinator.leadership.metadata;
        last = Instant::now();
        metadata.allocate_shard_ids(1).await.unwrap_err();
        eventually(|| !coordinator.leads()).await;
        assert_eq!(metadata.leader().as_deref(), Some(NAME));
    }
    // At least 0.1 s, then half as long again each time
    assert!(waits[1] >= Duration::from_millis(100), "{waits:?}");
    assert!(waits[5] >= Duration::from_millis(506), "{waits:?}");

    eventually(|| coordinator.leads()).await;
    let metadata = &coordinator.leadership.metadata;
    assert_eq!(metadata.allocate_shard_ids(1).await.unwrap(), 60);
    assert_eq!(coordinator.led.borrow().len(), 7);
    coordinator.ctx.cancel();
    lead.await.unwrap();
}

/// Metadata that closes, as it does once the coordinator closes, ends the leadership at once, though its context
/// hasn't ended: it isn't a failure to try again later.
#[compio::test]
async fn test_lead_ends_once_the_metadata_closes() {
    let coordinator = Fixture::new().await;
    // It fails, and waits before it tries again
    coordinator.documents.is_config_invalid.set(true);
    let lead = coordinator.lead();
    oxia_rt::sleep(Duration::from_millis(50)).await;
    assert_eq!(coordinator.leadership.metadata.leader(), None);

    coordinator.leadership.metadata.close().await;
    let ended = oxia_rt::timeout(Duration::from_secs(10), lead).await;
    ended.expect("it tries again").unwrap();
    assert!(!coordinator.ctx.is_cancelled());
}

/// The end of its context has a coordinator give up its leadership, and a standby stop its wait.
#[compio::test]
async fn test_lead_ends_with_its_context() {
    let leader = Fixture::new().await;
    let leading = leader.lead();
    eventually(|| leader.leads()).await;
    let standby = Fixture::on(&leader.shared);
    let waiting = standby.lead();
    oxia_rt::sleep(Duration::from_millis(5)).await;

    standby.ctx.cancel();
    waiting.await.unwrap();
    assert!(leader.leads());

    leader.ctx.cancel();
    leading.await.unwrap();
    assert!(!leader.leads());
    let next = MemoryProvider::new(&leader.shared.store, OTHER);
    assert_eq!(next.leader(), None);
    next.become_leader().await.unwrap();
}

type Former = Rc<RefCell<Option<Rc<Cluster<GatedProvider, FakeDataServers>>>>>;

/// A coordinator whose status a test can keep from being read, without its ports.
struct Fixture {
    ctx: CancellationToken,
    /// One coordinator at a time leads in the process of the tests, which has one gauge that says so.
    shared: Rc<fixtures::Fixture>,
    documents: Rc<Gate>,
    leadership: Rc<Leadership<GatedProvider, FakeDataServers>>,
    /// The instance ids of the clusters that it has led.
    led: Rc<RefCell<Vec<String>>>,
    /// The cluster that must have closed before it leads again.
    former: Former,
}

impl Fixture {
    async fn new() -> Self {
        let config = ClusterConfiguration {
            coordinators: vec![coordinator(NAME), coordinator(OTHER)],
            ..data_servers(1)
        };
        let status = ClusterStatus {
            instance_id: "cluster-a".to_owned(),
            ..Default::default()
        };
        Self::on(&Rc::new(fixtures::Fixture::with(config, status).await))
    }

    /// Another coordinator, on the same documents.
    fn on(shared: &Rc<fixtures::Fixture>) -> Self {
        let ctx = CancellationToken::new();
        let documents = Rc::new(Gate::default());
        let provider = GatedProvider {
            provider: MemoryProvider::new(&shared.store, NAME),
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
            shared: Rc::clone(shared),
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
