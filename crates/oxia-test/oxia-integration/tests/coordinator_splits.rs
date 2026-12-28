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
//! coordinator dies, or goes on without the leadership, or a data server dies, wherever the split is. The last ones
//! are of a member that has other entries than the rest of its child, as the child elects its first leaders.

#![cfg(compio_sim)]

use std::pin::Pin;
use std::time::Duration;

use compio_sim::fs::{Disk, DiskOp, OpFilter};
use compio_sim::net;
use compio_sim::rand::{below, chance};
use http::HeaderMap;
use oxia_integration::{
    Client, Cluster, Coordinator, Coordinators, Hold, Method, Step, Workload, install_dir,
    is_steady, join_all, namespace, scenario, wait_until,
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

/// More writes of a snapshot than a disk gets in a scenario.
const REFUSED_WRITES: u64 = 1000;

/// The writes that a leader takes, and never commits: more than the clients make until the split goes on.
const STALE_WRITES: i64 = 1000;

/// How long an install may take to fail.
const INSTALL: Duration = Duration::from_secs(1);

/// How long a split may take to go on without a member of a child, if it does.
const WITHOUT_MEMBER: Duration = Duration::from_secs(60);

/// How long the coordinator may take to connect again to a data server that started again.
const RECONNECTS: Duration = Duration::from_secs(10);

/// How long the data servers may take with the deletions that are under way. One that dies in the middle of one can't
/// delete the shard any more, as only a part of its files is left (oxia#2552): none is killed there until that is
/// repaired.
const DELETIONS: Duration = Duration::from_secs(1);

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
            let client = self.admins.client(&address).map_err(|e| e.to_string())?;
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

/// A split that goes on without a member of a child, whose data server is down. This one has the first entries of the
/// parent in its log, as its snapshot was early. The two others have nothing yet: once they get their snapshot, after
/// the last write, their logs are empty, and tell of no term.
struct UnevenSplit<'c> {
    coordinator: usize,
    parent: i64,
    child: i64,
    /// Asks the data servers for the child.
    copies: Coordinator<'c>,
    /// The data server of the member that is down.
    down: usize,
}

impl<'c> UnevenSplit<'c> {
    /// Goes on with the split that is `held`, and waits until only one member of a child has entries, on `down`. The
    /// disks of the others refuse their snapshots.
    async fn start(splits: &Splits<'c>, held: HeldSplit, down: usize) -> Result<Self, String> {
        let status = splits.coordinators.status().await;
        let parent = shard_of(&status, held.parent).ok_or("the parent is gone")?;
        let child = parent.split.child_shard_ids[below(2) as usize];
        let instance = &status.instance_id;
        let split = UnevenSplit {
            coordinator: held.coordinator,
            parent: held.parent,
            child,
            copies: Coordinator::taking_over(splits.cluster, instance, child, parent.term, down),
            down,
        };
        for i in split.others() {
            split.refuse_snapshots(splits.cluster.disk(i));
        }
        drop(held.hold);
        let has_snapshot = async || split.last_entry().await >= 0;
        wait_until(LIMIT, "the early snapshot", has_snapshot).await?;
        let snapshot = split.last_entry().await;
        let has_entries = async || split.last_entry().await > snapshot;
        wait_until(LIMIT, "the entries after it", has_entries).await?;
        Ok(split)
    }

    /// The data servers of the two other members.
    fn others(&self) -> impl Iterator<Item = usize> + use<> {
        let down = self.down;
        (0..3).filter(move |i| *i != down)
    }

    fn refuse_snapshots(&self, disk: Disk) {
        let writes = OpFilter::any().under(install_dir(self.child));
        let writes = writes.kinds([DiskOp::Write]);
        for n in 1..=REFUSED_WRITES {
            disk.fail_at(n, libc::EIO, writes.clone());
        }
    }

    /// The last entry of the member that goes down, -1 if it has none.
    async fn last_entry(&self) -> i64 {
        let status = self.copies.check_status(self.down).await;
        status.map_or(-1, |status| status.head_offset)
    }

    /// Lets the two others have their snapshots, and starts the data server that is down once the split has ended
    /// without it, or needs it. The coordinator has the child elect its first leader once what this returns is dropped.
    async fn bring_back(&self, splits: &Splits<'c>) -> (Hold, Result<(), String>) {
        let parent = self.parent;
        let ends = move |step: Step<'_>| Point::Ended.is_at(step, parent);
        let end = splits.coordinators.hold(self.coordinator, ends);
        // One that began before the last write would leave this write to the log
        oxia_rt::sleep(INSTALL).await;
        for i in self.others() {
            splits.cluster.disk(i).stop_failing();
        }
        let ended = end.reached(WITHOUT_MEMBER).await;
        net::heal_all();
        let started = splits.cluster.start(self.down).await;
        started.expect("the server starts again");
        oxia_rt::sleep(RECONNECTS).await;
        (end, ended)
    }

    /// Waits until the children have leaders, and then take writes.
    async fn complete(&self, splits: &Splits<'c>) -> Result<(), String> {
        let has_ended = |status: &ClusterStatus| is_steady(status) && !is_splitting(status);
        let coordinators = splits.coordinators;
        let ended = coordinators.wait_status(LIMIT, "the leaders of the children", has_ended);
        ended.await?;
        let completed = splits.wait_completed(Point::Ended, self.parent);
        splits.workload.during(completed).await
    }
}

/// Splits the shard, and kills a member of a child that has only the first entries. The parent goes on without it,
/// until the clients stop.
async fn leave_behind<'c>(splits: &Splits<'c>) -> Result<UnevenSplit<'c>, String> {
    let held = splits.hold(Point::Started).await?;
    let down = (held.leader + 1 + below(2) as usize) % splits.cluster.len();
    let split = UnevenSplit::start(splits, held, down).await?;
    splits.cluster.kill(down);
    splits.workload.wait_for_puts(LIMIT).await?;
    Ok(split)
}

/// Has the leader of the parent of `split` take writes that it can't commit, until its own member of the child has
/// them.
async fn write_stale<'c>(splits: &Splits<'c>, split: &UnevenSplit<'c>) -> Result<(), String> {
    let client = Client::of_shard(splits.cluster, split.parent);
    let last = split.last_entry().await + STALE_WRITES;
    let client = &client;
    let writes = (0..STALE_WRITES).map(|n| -> Pin<Box<dyn Future<Output = _> + '_>> {
        Box::pin(async move { client.write(split.down, &format!("stale-{n}"), b"v").await })
    });
    let arrived = async || split.last_entry().await >= last;
    tokio::select! {
        arrived = wait_until(LIMIT, "the writes that aren't committed", arrived) => arrived,
        ended = join_all(writes.collect()) => Err(format!("the writes ended: {:?}", ended.first())),
    }
}

/// Runs `faults` on a cluster of three data servers and two coordinators, with one shard, while clients write, and
/// checks what is left.
async fn run(faults: impl AsyncFnOnce(&Splits<'_>) -> Result<(), String>) -> Vec<String> {
    run_steps(async |splits: &Splits<'_>| {
        let faults = Box::pin(faults(splits));
        splits.workload.during(faults).await
    })
    .await
}

/// The same, for `steps` that say when the clients write: they don't, from their first puts on.
async fn run_steps(steps: impl AsyncFnOnce(&Splits<'_>) -> Result<(), String>) -> Vec<String> {
    let cluster = Cluster::for_coordinators(3);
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
    let steps = Box::pin(async {
        let first_puts = async {
            coordinators.wait_leader(0, LIMIT).await?;
            workload.wait_for_puts(LIMIT).await
        };
        workload.during(first_puts).await?;
        steps(&splits).await
    });
    let mut failures = Vec::new();
    failures.extend(steps.await.err());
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
            // Now and then with the machine of the leader of the parent
            let with_leader = chance(0.3);
            if with_leader && matches!(point, Point::Emptied) {
                oxia_rt::sleep(DELETIONS).await;
            }
            coordinators.kill(held.coordinator);
            if with_leader {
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
            if matches!(point, Point::Emptied) {
                oxia_rt::sleep(DELETIONS).await;
            }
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

/// A member of a child dies with the first entries of its parent, which the two others never had in their logs, and is
/// back before the first election. It has the highest term, and isn't up to date: another one leads, and gives it the
/// rest.
#[test]
fn test_member_of_a_child_that_is_behind_catches_up() {
    scenario("test_member_of_a_child_that_is_behind_catches_up", || {
        run_steps(async |splits: &Splits<'_>| {
            let split = splits.workload.during(leave_behind(splits)).await?;
            let (end, ended) = split.bring_back(splits).await;
            ended?;
            drop(end);
            split.complete(splits).await
        })
    });
}

/// The same, and the first leader of the child dies before that member has caught up. The third one leads then.
#[test]
fn test_leader_of_a_child_dies_as_another_member_is_behind() {
    scenario(
        "test_leader_of_a_child_dies_as_another_member_is_behind",
        || {
            run_steps(async |splits: &Splits<'_>| {
                let (cluster, coordinators) = (splits.cluster, splits.coordinators);
                let split = splits.workload.during(leave_behind(splits)).await?;
                let (end, ended) = split.bring_back(splits).await;
                ended?;
                split.refuse_snapshots(cluster.disk(split.down));
                let child = split.child;
                let leads = move |step: Step<'_>| match step {
                    Step::Answered(call) => {
                        call.method == Method::BecomeLeader && call.shard == child
                    }
                    _ => false,
                };
                let elected = coordinators.hold(split.coordinator, leads);
                drop(end);
                elected.reached(LIMIT).await?;
                // A data server that dies as it deletes a shard can't delete it any more
                let is_deleted = |status: &ClusterStatus| shard_of(status, split.parent).is_none();
                let deleted = coordinators.wait_status(LIMIT, "the deletion", is_deleted);
                deleted.await?;
                let calls = coordinators.calls();
                let first = calls.iter().rfind(|call| leads(Step::Answered(call)));
                let (first, term) = first.map(|c| (&c.data_server, c.term)).expect("the call");
                let mut servers = 0..cluster.len();
                let first = servers.find(|i| cluster.machine(*i).name() == *first);
                let first = first.expect("a data server of the cluster");
                cluster.kill(first);
                cluster.disk(split.down).stop_failing();
                drop(elected);
                let has_another = |status: &ClusterStatus| {
                    shard_of(status, child).is_some_and(|c| c.leader.is_set() && c.term > term)
                };
                let another = coordinators.wait_status(LIMIT, "another leader", has_another);
                another.await?;
                let started = cluster.start(first).await;
                started.expect("the server starts again");
                split.complete(splits).await
            })
        },
    );
}

/// The leader of the parent is cut off from the others, and takes writes that it never commits. Its own member of a
/// child gets them all the same, and dies with it. The parent elects another leader, which commits other entries in
/// their place. The member is back before the first election of the child, if the split ends without it: no election
/// could tell that its entries are wrong.
#[test]
fn test_member_of_a_child_with_entries_that_were_never_committed_loses_them() {
    let name = "test_member_of_a_child_with_entries_that_were_never_committed_loses_them";
    scenario(name, || {
        run_steps(async |splits: &Splits<'_>| {
            let cluster = splits.cluster;
            let faults = async {
                let held = splits.hold(Point::Started).await?;
                let down = held.leader;
                let split = UnevenSplit::start(splits, held, down).await?;
                for i in split.others() {
                    net::partition(cluster.machine(down), cluster.machine(i));
                }
                write_stale(splits, &split).await?;
                cluster.kill(down);
                splits.workload.wait_for_puts(LIMIT).await?;
                Ok::<_, String>(split)
            };
            let split = splits.workload.during(Box::pin(faults)).await?;
            // The split needs that member. Should it end without it, the checks have to find what that does
            let (end, _) = split.bring_back(splits).await;
            drop(end);
            split.complete(splits).await
        })
    });
}
