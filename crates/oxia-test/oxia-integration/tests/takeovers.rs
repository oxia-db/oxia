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

//! Scenarios of the leadership of the coordinators (docs/rust/5-testing.md §5): one that dies, that is cut off or
//! that is paused, wherever it is in an election, and the next one that takes over, while clients write.

#![cfg(compio_sim)]

use std::num::NonZeroUsize;
use std::time::Duration;

use compio_sim::rand::{below, chance};
use oxia_integration::{
    Cluster, Coordinators, Hold, Method, Step, Workload, is_steady, namespace, scenario,
};
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{ClusterStatus, ShardMetadata};

/// How long each thing that a scenario waits for may take: a lease of 15 s expires first, and a data server that is
/// back is tried again after a minute at most.
const LIMIT: Duration = Duration::from_secs(300);

const KEYS: usize = 4;

/// The coordinators of a scenario.
const COORDINATORS: usize = 2;

/// Where an election of a shard is held.
#[derive(Clone, Copy, Debug)]
enum Point {
    /// The coordinator, which has just started to lead, has read the shard, and asks its members for their status
    /// before it elects.
    Read,
    /// Before the new term is stored.
    NewTerm,
    /// The new term is stored, and no data server has heard of it.
    NewTermStored,
    /// A data server is fenced in the new term.
    Fenced,
    /// Before the leader is stored, once a majority is fenced.
    Leader,
    /// The leader is stored, and hasn't heard that it leads.
    LeaderStored,
    /// The leader leads.
    Led,
}

impl Point {
    /// Whether `step` is this point of an election of `shard` in a term after `term`.
    fn is_at(self, step: Step<'_>, shard: i64, term: i64) -> bool {
        let of_call = |method| match step {
            Step::Call(call) | Step::Answered(call) => {
                call.method == method && call.shard == shard && (call.term > term || call.term < 0)
            }
            Step::Store(_) | Step::Stored(_) => false,
        };
        let stored = match step {
            Step::Store(status) | Step::Stored(status) => {
                shard_of(status, shard).filter(|shard| shard.term > term)
            }
            Step::Call(_) | Step::Answered(_) => None,
        };
        let is_led = stored.map(|shard| shard.leader.is_set());
        match (self, step) {
            (Point::Read, Step::Call(_)) => of_call(Method::GetStatus),
            (Point::NewTerm, Step::Store(_)) | (Point::NewTermStored, Step::Stored(_)) => {
                is_led == Some(false)
            }
            (Point::Fenced, Step::Answered(_)) => of_call(Method::NewTerm),
            (Point::Leader, Step::Store(_)) | (Point::LeaderStored, Step::Stored(_)) => {
                is_led == Some(true)
            }
            (Point::Led, Step::Answered(_)) => of_call(Method::BecomeLeader),
            _ => false,
        }
    }
}

fn shard_of(status: &ClusterStatus, shard: i64) -> Option<&ShardMetadata> {
    let mut namespaces = status.namespaces.values();
    namespaces.find_map(|namespace| namespace.shards.get(&shard))
}

/// An election of a shard that is held, as its leader died.
struct HeldElection {
    hold: Hold,
    coordinator: usize,
    shard: i64,
    /// The term before it.
    term: i64,
    /// The data server that led the shard, which is down.
    down: usize,
}

/// Kills the data server that leads a shard, and holds the election that follows at `point`, on `coordinator`, which
/// leads.
async fn hold_election(
    cluster: &Cluster,
    coordinators: &Coordinators<'_>,
    coordinator: usize,
    point: Point,
) -> Result<HeldElection, String> {
    let steady = coordinators.wait_status(LIMIT, "a leader of each shard", is_steady);
    steady.await?;
    let status = coordinators.status().await;
    let shards = &status.namespaces[DEFAULT_NAMESPACE].shards;
    let (&shard, stored) = shards
        .iter()
        .nth(below(shards.len() as u64) as usize)
        .expect("checked: one of them");
    let (term, down) = (stored.term, coordinators.number(&stored.leader));
    let hold = coordinators.hold(coordinator, move |step| point.is_at(step, shard, term));
    cluster.kill(down);
    let reached = hold.reached(LIMIT).await;
    reached.map_err(|failure| format!("{point:?}: {failure}"))?;
    Ok(HeldElection {
        hold,
        coordinator,
        shard,
        term,
        down,
    })
}

/// Waits until `shard` has a leader in a term after `term`.
async fn wait_elected(
    coordinators: &Coordinators<'_>,
    shard: i64,
    term: i64,
) -> Result<(), String> {
    let elected = coordinators.wait_status(LIMIT, "another election", |status| {
        shard_of(status, shard).is_some_and(|shard| shard.term > term && shard.leader.is_set())
    });
    elected.await
}

/// Two coordinators take turns: the one that leads dies, closes, or can't reach the documents or anything at all until
/// the other one leads, with a data server that is down half of the time, for elections in the middle of it.
#[test]
fn test_coordinators_take_turns() {
    scenario("test_coordinators_take_turns", || async move {
        let cluster = Cluster::new(3, NonZeroUsize::MIN);
        cluster.start_all().await.expect("the servers start");
        let coordinators = Coordinators::new(&cluster, COORDINATORS).await;
        coordinators
            .configure(|config| config.namespaces.push(namespace(DEFAULT_NAMESPACE, 2, 3)))
            .await;
        coordinators.start_all().await;
        let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, KEYS);
        let turns = async {
            let mut leader = coordinators.wait_leader(0, LIMIT).await?;
            workload.wait_for_puts(LIMIT).await?;
            for _ in 0..4 {
                let down = below(cluster.len() as u64) as usize;
                if chance(0.5) {
                    cluster.kill(down);
                }
                sleep_up_to(Duration::from_secs(3)).await;
                let is_gone = chance(0.5);
                let lease = coordinators.leases();
                match (is_gone, chance(0.5)) {
                    (true, true) => coordinators.kill(leader),
                    (true, false) => coordinators.close(leader).await,
                    (false, true) => coordinators.cut_off(leader),
                    (false, false) => coordinators.pause(leader),
                }
                let next = coordinators.wait_leader(lease, LIMIT).await?;
                sleep_up_to(Duration::from_secs(3)).await;
                if is_gone {
                    coordinators.start(leader).await;
                } else {
                    coordinators.reconnect(leader);
                }
                if !cluster.is_running(down) {
                    cluster.start(down).await.expect("the server starts again");
                }
                workload.wait_for_puts(LIMIT).await?;
                leader = next;
            }
            Ok::<_, String>(())
        };
        let mut failures = Vec::new();
        failures.extend(workload.during(turns).await.err());
        failures.extend(coordinators.verify(&workload, LIMIT).await);
        failures
    });
}

/// The coordinator dies at each point of an election, and the next one goes on from what it stored.
#[test]
fn test_coordinator_dies_in_an_election() {
    scenario("test_coordinator_dies_in_an_election", || async move {
        let cluster = Cluster::new(3, NonZeroUsize::MIN);
        cluster.start_all().await.expect("the servers start");
        let coordinators = Coordinators::new(&cluster, COORDINATORS).await;
        coordinators
            .configure(|config| config.namespaces.push(namespace(DEFAULT_NAMESPACE, 2, 3)))
            .await;
        coordinators.start_all().await;
        let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, KEYS);
        let deaths = async {
            let mut lease = 0;
            for point in [
                Point::NewTerm,
                Point::NewTermStored,
                Point::Fenced,
                Point::Leader,
                Point::LeaderStored,
                Point::Led,
            ] {
                let leader = coordinators.wait_leader(lease, LIMIT).await?;
                workload.wait_for_puts(LIMIT).await?;
                let held = hold_election(&cluster, &coordinators, leader, point).await?;
                lease = coordinators.leases();
                coordinators.kill(leader);
                drop(held.hold);
                coordinators.start(leader).await;
                workload.wait_for_puts(LIMIT).await?;
                cluster
                    .start(held.down)
                    .await
                    .expect("the server starts again");
            }
            Ok::<_, String>(())
        };
        let mut failures = Vec::new();
        failures.extend(workload.during(deaths).await.err());
        failures.extend(coordinators.verify(&workload, LIMIT).await);
        failures
    });
}

/// oxia#2536: in a handover, the election of the coordinator that led goes on while the next one elects. It takes no
/// term that the next one has: it is held after it read the shard, then before it stores the new term.
#[test]
fn test_overtaken_election_takes_no_term_of_the_next_coordinator() {
    scenario(
        "test_overtaken_election_takes_no_term_of_the_next_coordinator",
        || overtake([Point::Read, Point::NewTerm]),
    );
}

/// oxia#2536: as before, and the election was held after it fenced a data server, then before it stored its leader:
/// it makes no leader, in a term that the next coordinator left behind.
#[test]
fn test_overtaken_election_makes_no_leader() {
    scenario("test_overtaken_election_makes_no_leader", || {
        overtake([Point::Fenced, Point::Leader])
    });
}

/// Holds an election at each of `points`, until another coordinator has taken over and elected, and lets it go on:
/// paused until then, or for a while as if it still led.
async fn overtake(points: [Point; 2]) -> Vec<String> {
    let cluster = Cluster::new(3, NonZeroUsize::MIN);
    cluster.start_all().await.expect("the servers start");
    let coordinators = Coordinators::new(&cluster, COORDINATORS).await;
    coordinators
        .configure(|config| config.namespaces.push(namespace(DEFAULT_NAMESPACE, 2, 3)))
        .await;
    coordinators.start_all().await;
    let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, KEYS);
    let overtaken = async {
        for (round, point) in points.into_iter().enumerate() {
            let leader = coordinators.wait_leader(0, LIMIT).await?;
            workload.wait_for_puts(LIMIT).await?;
            let is_misled = chance(0.5);
            let take_leadership = |coordinator| {
                if is_misled {
                    coordinators.mislead(coordinator);
                } else {
                    coordinators.pause(coordinator);
                }
            };
            let held = if matches!(point, Point::Read) {
                hold_start(&cluster, &coordinators, leader, take_leadership).await?
            } else {
                let held = hold_election(&cluster, &coordinators, leader, point).await?;
                take_leadership(leader);
                held
            };
            wait_elected(&coordinators, held.shard, held.term).await?;
            // Both change the status meanwhile, if the one that is held believes that it leads
            let added = format!("added-{round}");
            coordinators
                .configure(|config| config.namespaces.push(namespace(&added, 1, 3)))
                .await;
            sleep_up_to(Duration::from_secs(2)).await;
            drop(held.hold);
            sleep_up_to(Duration::from_secs(5)).await;
            coordinators.reconnect(held.coordinator);
            cluster
                .start(held.down)
                .await
                .expect("the server starts again");
            workload.wait_for_puts(LIMIT).await?;
        }
        Ok::<_, String>(())
    };
    let mut failures = Vec::new();
    failures.extend(workload.during(overtaken).await.err());
    failures.extend(coordinators.verify(&workload, LIMIT).await);
    failures
}

/// Closes `leader`, and holds the coordinator that takes over after it read the shards, until `leader` is back, leads
/// again by `take_leadership`, and has a dead leader of a shard to replace.
async fn hold_start(
    cluster: &Cluster,
    coordinators: &Coordinators<'_>,
    leader: usize,
    take_leadership: impl Fn(usize),
) -> Result<HeldElection, String> {
    let steady = coordinators.wait_status(LIMIT, "a leader of each shard", is_steady);
    steady.await?;
    let status = coordinators.status().await;
    let shards = &status.namespaces[DEFAULT_NAMESPACE].shards;
    let (&shard, stored) = shards.first_key_value().expect("the namespace has shards");
    let (term, down) = (stored.term, coordinators.number(&stored.leader));
    let late = (leader + 1) % COORDINATORS;
    let hold = coordinators.hold(late, move |step| Point::Read.is_at(step, shard, term));
    coordinators.close(leader).await;
    hold.reached(LIMIT).await?;
    coordinators.start(leader).await;
    let lease = coordinators.leases();
    take_leadership(late);
    coordinators.wait_leader(lease, LIMIT).await?;
    cluster.kill(down);
    Ok(HeldElection {
        hold,
        coordinator: late,
        shard,
        term,
        down,
    })
}

async fn sleep_up_to(limit: Duration) {
    oxia_rt::sleep(Duration::from_millis(below(limit.as_millis() as u64))).await;
}

/// The leading coordinator is paused as it stores the new term of a shard whose data servers are all healthy, and the
/// store arrives once the next coordinator leads, which has changed nothing yet: it is as good as its own. The shard
/// has no leader in the status from then on, and the next coordinator has to find out, and elect one.
#[test]
fn test_late_store_leaves_no_shard_without_a_leader() {
    scenario(
        "test_late_store_leaves_no_shard_without_a_leader",
        || async move {
            let cluster = Cluster::new(3, NonZeroUsize::MIN);
            cluster.start_all().await.expect("the servers start");
            let coordinators = Coordinators::new(&cluster, COORDINATORS).await;
            coordinators
                .configure(|config| config.namespaces.push(namespace(DEFAULT_NAMESPACE, 3, 3)))
                .await;
            coordinators.start_all().await;
            let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, KEYS);
            let late = async {
                let leader = coordinators.wait_leader(0, LIMIT).await?;
                workload.wait_for_puts(LIMIT).await?;
                // One data server leads nothing once it is back: a leader moves there in the next round
                let down = below(cluster.len() as u64) as usize;
                cluster.kill(down);
                workload.wait_for_puts(LIMIT).await?;
                let hold = coordinators.hold(
                    leader,
                    |step| matches!(step, Step::Store(status) if !has_leaders(status)),
                );
                cluster.start(down).await.expect("the server starts again");
                hold.reached(LIMIT).await?;
                let lease = coordinators.leases();
                coordinators.pause(leader);
                coordinators.wait_leader(lease, LIMIT).await?;
                // Less than the time to its first round, which changes the status
                sleep_up_to(Duration::from_secs(20)).await;
                drop(hold);
                coordinators.reconnect(leader);
                // The next coordinator changes the status, and gets to see it
                coordinators
                    .configure(|config| config.namespaces.push(namespace("added", 1, 3)))
                    .await;
                let added = coordinators.wait_status(LIMIT, "the namespace", |status| {
                    status.namespaces.contains_key("added")
                });
                added.await?;
                workload.wait_for_puts(LIMIT).await
            };
            let mut failures = Vec::new();
            failures.extend(workload.during(late).await.err());
            failures.extend(coordinators.verify(&workload, LIMIT).await);
            failures
        },
    );
}

fn has_leaders(status: &ClusterStatus) -> bool {
    let mut shards = status.namespaces.values().flat_map(|n| n.shards.values());
    shards.all(|shard| shard.leader.is_set())
}
