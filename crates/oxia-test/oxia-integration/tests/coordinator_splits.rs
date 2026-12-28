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

//! Scenarios of the splits that the coordinators drive (docs/rust/5-testing.md §5): while clients write, a
//! coordinator dies, or goes on without the leadership, or a data server dies, wherever the split is.

#![cfg(compio_sim)]

use std::num::NonZeroUsize;
use std::time::Duration;

use compio_sim::rand::{below, chance};
use http::HeaderMap;
use oxia_integration::{
    Cluster, Coordinators, Hold, Method, Step, Workload, is_steady, namespace, scenario,
};
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{
    ClusterStatus, ShardMetadata, ShardStatus, SplitPhase, SplitShardRequest,
};
use oxia_rpc::client::ClientPool;

/// How long each thing that a scenario waits for may take. A split is given up after 5 minutes, and the next
/// coordinator that leads counts them again.
const LIMIT: Duration = Duration::from_secs(1200);

/// The first eight have some in each half of the hashes. A shard without a write has no entry to compare its
/// members by.
const KEYS: usize = 8;

const COORDINATORS: usize = 2;

/// Where a split is held.
#[derive(Clone, Copy, Debug)]
enum Point {
    /// The children are stored.
    Started,
    /// The term of the parent is stored for the children, before any member is emptied.
    Bootstrap,
    /// A member of a child is emptied, and not fenced.
    Emptied,
    /// The leader of the parent streams to a member.
    Observed,
    /// The children catch up.
    CatchUp,
    /// The parent is about to be frozen.
    Cutover,
    /// The parent is frozen.
    Frozen,
    /// Before the store of the point of no return.
    Return,
    /// The point of no return is stored, and the parent isn't fenced.
    Finalize,
    /// A member of the parent is fenced.
    Fenced,
    /// Before the store of the end.
    End,
    /// The end is stored: the parent isn't deleted, and the children have no leader.
    Ended,
}

const POINTS: [Point; 12] = [
    Point::Started,
    Point::Bootstrap,
    Point::Emptied,
    Point::Observed,
    Point::CatchUp,
    Point::Cutover,
    Point::Frozen,
    Point::Return,
    Point::Finalize,
    Point::Fenced,
    Point::End,
    Point::Ended,
];

impl Point {
    /// Whether `step` is this point of the split of `parent`.
    fn is_at(self, step: Step<'_>, parent: i64) -> bool {
        let answered = |method| match step {
            Step::Answered(call) => call.method == method,
            _ => false,
        };
        let (is_stored, status) = match step {
            Step::Store(status) => (false, status),
            Step::Stored(status) => (true, status),
            Step::Call(call) | Step::Answered(call) => {
                return match self {
                    // The ids of the children come after its own
                    Point::Emptied => answered(Method::DeleteShard) && call.shard > parent,
                    Point::Observed => answered(Method::AddFollower) && call.shard == parent,
                    Point::Frozen => answered(Method::FreezeShard),
                    Point::Fenced => answered(Method::NewTerm) && call.shard == parent,
                    _ => false,
                };
            }
        };
        let Some(shard) = shard_of(status, parent) else {
            return false;
        };
        let phase = shard.split.is_set().then(|| shard.split.phase_or_default());
        let mut children = shard.split.child_shard_ids.iter();
        let has_begun =
            children.any(|id| shard_of(status, *id).is_some_and(|child| child.term == shard.term));
        let (stored, expected) = match self {
            Point::Started => (true, phase == Some(SplitPhase::Bootstrap) && !has_begun),
            Point::Bootstrap => (true, phase == Some(SplitPhase::Bootstrap) && has_begun),
            Point::CatchUp => (true, phase == Some(SplitPhase::CatchUp)),
            Point::Cutover => (true, phase == Some(SplitPhase::Cutover)),
            Point::Return => (false, phase == Some(SplitPhase::Finalize)),
            Point::Finalize => (true, phase == Some(SplitPhase::Finalize)),
            Point::End => (false, shard.status == ShardStatus::Deleting),
            Point::Ended => (true, shard.status == ShardStatus::Deleting),
            Point::Emptied | Point::Observed | Point::Frozen | Point::Fenced => return false,
        };
        is_stored == stored && expected
    }
}

fn shard_of(status: &ClusterStatus, shard: i64) -> Option<&ShardMetadata> {
    status.namespaces.get(DEFAULT_NAMESPACE)?.shards.get(&shard)
}

/// A split that is held.
struct HeldSplit {
    hold: Hold,
    coordinator: usize,
    parent: i64,
    /// The data server that leads the parent.
    leader: usize,
}

/// The cluster of a scenario, with one shard, and what goes on in it.
struct Splits<'c> {
    cluster: &'c Cluster,
    coordinators: &'c Coordinators<'c>,
    workload: &'c Workload<'c>,
    admins: ClientPool,
}

impl Splits<'_> {
    /// Has the coordinator that leads split the shard, and holds it at `point`.
    async fn hold(&self, point: Point) -> Result<HeldSplit, String> {
        let coordinator = self.coordinators.wait_leader(0, LIMIT).await?;
        let steady = self.coordinators.wait_status(LIMIT, "a leader", is_steady);
        steady.await?;
        let status = self.coordinators.status().await;
        let mut shards = status.namespaces[DEFAULT_NAMESPACE].shards.iter();
        let (&parent, shard) = shards.next().expect("the namespace has a shard");
        let leader = self.coordinators.number(&shard.leader);
        let hold = self
            .coordinators
            .hold(coordinator, move |step| point.is_at(step, parent));
        let reached = tokio::select! {
            reached = hold.reached(LIMIT) => reached,
            never = self.split(coordinator, parent) => never,
        };
        reached.map_err(|failure| format!("{point:?}: {failure}"))?;
        Ok(HeldSplit {
            hold,
            coordinator,
            parent,
            leader,
        })
    }

    /// Asks `coordinator` to split `shard`, until it does: it can refuse while the members of the shard catch up.
    /// Never returns.
    async fn split(&self, coordinator: usize, shard: i64) -> Result<(), String> {
        let request = SplitShardRequest {
            namespace: DEFAULT_NAMESPACE.to_owned(),
            shard,
            ..SplitShardRequest::default()
        };
        let request = buffa::Message::encode_to_bytes(&request);
        let address = self.coordinators.public_address(coordinator);
        loop {
            let client = self.admins.connect(&address).map_err(|e| e.to_string())?;
            let path = "/io.oxia.proto.v1.OxiaAdmin/SplitShard";
            let limit = Some(Duration::from_secs(10));
            let split = client.invoke(path, request.clone(), HeaderMap::new(), limit);
            if split.await.is_ok() {
                std::future::pending::<()>().await;
            }
            oxia_rt::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Waits until the split of `parent`, which was held at `point`, has ended, and its shards take writes. It has
    /// to be complete: there was time for it.
    async fn wait_completed(&self, point: Point, parent: i64) -> Result<(), String> {
        let has_ended = |status: &ClusterStatus| is_steady(status) && !is_splitting(status);
        let ended = self
            .coordinators
            .wait_status(LIMIT, "the end of the split", has_ended);
        ended.await?;
        self.workload.wait_for_puts(LIMIT).await?;
        if shard_of(&self.coordinators.status().await, parent).is_some() {
            return Err(format!("{point:?}: the split was given up"));
        }
        Ok(())
    }
}

/// Whether a split hasn't ended, or a shard of the last one isn't deleted yet.
fn is_splitting(status: &ClusterStatus) -> bool {
    let namespace = status.namespaces.get(DEFAULT_NAMESPACE);
    let mut shards = namespace.into_iter().flat_map(|n| n.shards.values());
    shards.any(|shard| shard.split.is_set() || shard.status == ShardStatus::Deleting)
}

/// Runs `faults` on a cluster of three data servers and two coordinators, with one shard, while clients write, and
/// checks what is left.
async fn run(faults: impl AsyncFnOnce(&Splits<'_>) -> Result<(), String>) -> Vec<String> {
    let cluster = Cluster::new(3, NonZeroUsize::MIN);
    cluster.start_all().await.expect("the servers start");
    let coordinators = Coordinators::new(&cluster, COORDINATORS).await;
    coordinators
        .configure(|config| config.namespaces.push(namespace(DEFAULT_NAMESPACE, 1, 3)))
        .await;
    coordinators.start_all().await;
    let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, KEYS);
    let splits = Splits {
        cluster: &cluster,
        coordinators: &coordinators,
        workload: &workload,
        admins: ClientPool::new(None, None),
    };
    let faults = Box::pin(async {
        coordinators.wait_leader(0, LIMIT).await?;
        workload.wait_for_puts(LIMIT).await?;
        faults(&splits).await
    });
    let mut failures = Vec::new();
    failures.extend(workload.during(faults).await.err());
    failures.extend(coordinators.verify(&workload, LIMIT).await);
    failures
}

fn any_point() -> Point {
    POINTS[below(POINTS.len() as u64) as usize]
}

async fn sleep_up_to(limit: Duration) {
    oxia_rt::sleep(Duration::from_millis(below(limit.as_millis() as u64))).await;
}

/// The coordinator dies, and the next one completes the split from what is stored.
#[test]
fn test_coordinator_dies_in_a_split() {
    scenario("test_coordinator_dies_in_a_split", || {
        run(async |splits: &Splits<'_>| {
            let (cluster, coordinators) = (splits.cluster, splits.coordinators);
            let point = any_point();
            let held = splits.hold(point).await?;
            let lease = coordinators.leases();
            coordinators.kill(held.coordinator);
            // Now and then with the machine of the leader of the parent
            if chance(0.3) {
                cluster.kill(held.leader);
            }
            drop(held.hold);
            sleep_up_to(Duration::from_secs(20)).await;
            coordinators.start(held.coordinator).await;
            coordinators.wait_leader(lease, LIMIT).await?;
            sleep_up_to(Duration::from_secs(20)).await;
            if !cluster.is_running(held.leader) {
                let started = cluster.start(held.leader).await;
                started.expect("the server starts again");
            }
            splits.wait_completed(point, held.parent).await
        })
    });
}

/// Another coordinator takes over, and the one that was driving the split goes on beside it, as it was paused, or
/// isn't told that it doesn't lead any more. Between them, they lose no write.
#[test]
fn test_overtaken_coordinator_goes_on_with_a_split() {
    scenario("test_overtaken_coordinator_goes_on_with_a_split", || {
        run(async |splits: &Splits<'_>| {
            let coordinators = splits.coordinators;
            let point = any_point();
            let held = splits.hold(point).await?;
            let lease = coordinators.leases();
            if chance(0.7) {
                coordinators.mislead(held.coordinator);
            } else {
                coordinators.pause(held.coordinator);
            }
            coordinators.wait_leader(lease, LIMIT).await?;
            // From the first calls of the next one, up to the end of the split
            sleep_up_to(Duration::from_secs(3)).await;
            drop(held.hold);
            sleep_up_to(Duration::from_secs(20)).await;
            coordinators.reconnect(held.coordinator);
            splits.wait_completed(point, held.parent).await
        })
    });
}

/// A data server dies, the one that leads the parent or another one, with its members of the children, and is back
/// a while later. The split starts over, or goes on without it.
#[test]
fn test_data_server_dies_in_a_split() {
    scenario("test_data_server_dies_in_a_split", || {
        run(async |splits: &Splits<'_>| {
            let cluster = splits.cluster;
            let point = any_point();
            let held = splits.hold(point).await?;
            let down = if chance(0.5) {
                held.leader
            } else {
                (held.leader + 1 + below(2) as usize) % cluster.len()
            };
            cluster.kill(down);
            // The coordinator may hear of it first
            sleep_up_to(Duration::from_secs(5)).await;
            drop(held.hold);
            sleep_up_to(Duration::from_secs(60)).await;
            let started = cluster.start(down).await;
            started.expect("the server starts again");
            splits.wait_completed(point, held.parent).await
        })
    });
}
