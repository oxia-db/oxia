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

//! Scenarios of the replicas that move (docs/rust/5-testing.md §5): a data server joins the cluster in the place of
//! another one, which is drained, and the coordinator dies wherever it is in it, while clients write.

#![cfg(compio_sim)]

use std::net::SocketAddr;
use std::time::Duration;

use compio_sim::rand::{below, chance};
use oxia_integration::{
    Cluster, Coordinators, Loss, Method, Step, Workload, is_steady, namespace, scenario,
};
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{
    ClusterStatus, DataServerIdentity, DataServerState, ShardMetadata,
};

/// How long each thing that a scenario waits for may take: a lease of 15 s expires first, and a data server that is
/// back is tried again after a minute at most.
const LIMIT: Duration = Duration::from_secs(300);

const KEYS: usize = 4;

/// How many points a seed takes: each costs seconds, and the seeds together take them all.
const ROUNDS: usize = 2;

/// How long the data servers may take to make the shards that they get, and to delete those that they had. One that dies
/// in the middle of it can't open the shard any more (oxia#2631), nor delete it (oxia#2552): none is killed there until
/// both are repaired.
const FILES: Duration = Duration::from_secs(1);

/// The annotation of the configuration that confirms the drain of a data server, whose name is free from then on.
const CONFIRMED: &str = "confirmed-drained-data-servers";

/// Where the coordinator dies, as a data server leaves the cluster.
#[derive(Clone, Copy, Debug)]
enum Point {
    /// The new term of a shard that moves is stored, and no data server has heard of it.
    NewTermStored,
    /// A data server is fenced in the new term.
    Fenced,
    /// Before the new ensemble of a shard is stored, with its leader.
    Change,
    /// The new ensemble is stored, and its leader hasn't heard that it leads.
    ChangeStored,
    /// The leader of the new ensemble leads.
    Led,
    /// Before it is stored that the last shard has caught up without the data server.
    CaughtUp,
    /// It is stored that the data server leaves.
    Draining,
    /// The data server has deleted a copy that it doesn't need any more.
    CopyDeleted,
    /// Before it is stored that the data server is drained.
    Drained,
    /// It is stored that the data server is drained.
    DrainedStored,
}

impl Point {
    /// Whether `step` is this point as the data server `name` leaves the cluster of `before`.
    fn is_at(self, step: Step<'_>, name: &str, before: &ClusterStatus) -> bool {
        let is_new = |shard: i64, term: i64| {
            shards(before).any(|(id, stored)| id == shard && term > stored.term)
        };
        let is_changing = |status| {
            shards(status).any(|(_, shard)| shard.ensemble_change.from.name_or_default() == name)
        };
        let is_in = |status, state: DataServerState| state_of(status, name) == Some(state);
        match (self, step) {
            (Point::NewTermStored, Step::Stored(status)) => {
                shards(status).any(|(id, shard)| is_new(id, shard.term))
            }
            (Point::Fenced, Step::Answered(call)) => {
                call.method == Method::NewTerm && is_new(call.shard, call.term)
            }
            (Point::Change, Step::Store(status)) | (Point::ChangeStored, Step::Stored(status)) => {
                is_changing(status)
            }
            (Point::Led, Step::Answered(call)) => {
                call.method == Method::BecomeLeader && is_new(call.shard, call.term)
            }
            (Point::CaughtUp, Step::Store(status)) => {
                !is_changing(status)
                    && shards(status).all(|(_, shard)| {
                        let mut members = shard.ensemble.iter();
                        members.all(|member| member.name_or_default() != name)
                    })
            }
            (Point::Draining, Step::Stored(status)) => {
                is_in(status, DataServerState::DATA_SERVER_STATE_DRAINING)
            }
            (Point::CopyDeleted, Step::Answered(call)) => {
                call.method == Method::DeleteShard && call.data_server == name
            }
            (Point::Drained, Step::Store(status))
            | (Point::DrainedStored, Step::Stored(status)) => {
                is_in(status, DataServerState::DATA_SERVER_STATE_DRAINED)
            }
            _ => false,
        }
    }
}

/// The points of a change of members, in their order.
const CHANGE: [Point; 6] = [
    Point::NewTermStored,
    Point::Fenced,
    Point::Change,
    Point::ChangeStored,
    Point::Led,
    Point::CaughtUp,
];

/// The points of a drain, in their order.
const DRAIN: [Point; 4] = [
    Point::Draining,
    Point::CopyDeleted,
    Point::Drained,
    Point::DrainedStored,
];

fn shards(status: &ClusterStatus) -> impl Iterator<Item = (i64, &ShardMetadata)> {
    let namespaces = status.namespaces.values();
    let shards = namespaces.flat_map(|namespace| &namespace.shards);
    shards.map(|(id, shard)| (*id, shard))
}

fn state_of(status: &ClusterStatus, name: &str) -> Option<DataServerState> {
    let state = status.data_servers.get(name)?.state;
    state.as_known()
}

/// The coordinator dies at any point of a change of the members of a shard, and the next one goes on from what it
/// stored.
#[test]
fn test_coordinator_dies_in_a_change_of_members() {
    scenario("test_coordinator_dies_in_a_change_of_members", || {
        replace_data_servers(&CHANGE, &[Loss::Killed])
    });
}

/// As [`test_coordinator_dies_in_a_change_of_members`], but the coordinator goes on with the change once the next one
/// leads: as after a pause, or as if it still led.
#[test]
fn test_overtaken_change_of_members() {
    scenario("test_overtaken_change_of_members", || {
        replace_data_servers(&CHANGE, &[Loss::Paused, Loss::Misled])
    });
}

/// The coordinator dies at any point of the drain of a data server that left the configuration, and the next one
/// ends it.
#[test]
fn test_coordinator_dies_in_a_drain() {
    scenario("test_coordinator_dies_in_a_drain", || {
        replace_data_servers(&DRAIN, &[Loss::Killed])
    });
}

/// As [`test_overtaken_change_of_members`], in a drain.
#[test]
fn test_overtaken_drain() {
    scenario("test_overtaken_drain", || {
        replace_data_servers(&DRAIN, &[Loss::Paused, Loss::Misled])
    });
}

/// A data server leaves the configuration, and is back in it before its drain ends, at any point of the move of its
/// shards, while the coordinator loses the leadership: it stays, and gets shards again.
#[test]
fn test_data_server_is_back_before_the_end_of_its_drain() {
    let points = [&DRAIN[..1], &CHANGE[..5]].concat();
    let run = move || bring_back_data_servers(points.clone());
    scenario("test_data_server_is_back_before_the_end_of_its_drain", run);
}

/// The data servers move to other addresses, one after the other, while clients write, and the coordinator can die on
/// the way: the members of each shard and the coordinator know the new one in the end.
#[test]
fn test_data_servers_move_to_other_addresses() {
    scenario("test_data_servers_move_to_other_addresses", || async move {
        let cluster = Cluster::for_coordinators(3);
        cluster.start_all().await.expect("the servers start");
        let coordinators = Coordinators::new(&cluster, 2).await;
        coordinators
            .configure(|config| config.namespaces.push(namespace(DEFAULT_NAMESPACE, 2, 3)))
            .await;
        coordinators.start_all().await;
        let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, KEYS);
        let moves = async {
            let mut lease = 0;
            for i in 0..cluster.len() {
                let leader = coordinators.wait_leader(lease, LIMIT).await?;
                let steady = coordinators.wait_status(LIMIT, "a leader of each shard", is_steady);
                steady.await?;
                workload.wait_for_puts(LIMIT).await?;

                let machine = cluster.machine(i);
                // The other one that its ports listen on
                let old: SocketAddr = cluster.internal_address(i).parse().expect("an address");
                let new = SocketAddr::new(machine.ip6().into(), old.port()).to_string();
                coordinators
                    .configure(|config| {
                        let mut servers = config.servers.iter_mut();
                        let server = servers.find(|s| s.name_or_default() == machine.name());
                        server.expect("it is configured").internal.clone_from(&new);
                    })
                    .await;
                if chance(0.5) {
                    sleep_up_to(Duration::from_millis(100)).await;
                    lease = coordinators.leases();
                    coordinators.kill(leader);
                    coordinators.start(leader).await;
                }
                let known = coordinators.wait_status(LIMIT, "the new address", |status| {
                    let members = shards(status).flat_map(|(_, shard)| &shard.ensemble);
                    let mut members = members.filter(|m| m.name_or_default() == machine.name());
                    is_steady(status) && members.all(|member| member.internal == new)
                });
                known.await?;
            }
            workload.wait_for_puts(LIMIT).await
        };
        let mut failures = Vec::new();
        failures.extend(workload.during(moves).await.err());
        failures.extend(coordinators.verify(&workload, LIMIT).await);
        failures
    });
}

/// Has a data server take the place of another one, [`ROUNDS`] times. The coordinator that leads loses the leadership
/// at one of `points`, by one of `losses`. One of the two data servers can die then: the one that joins is back later,
/// and the one that leaves is drained without it.
async fn replace_data_servers(points: &[Point], losses: &[Loss]) -> Vec<String> {
    let cluster = Cluster::for_coordinators(4);
    cluster.start_all().await.expect("the servers start");
    let coordinators = Coordinators::new(&cluster, 2).await;
    let mut spare = 3;
    coordinators
        .configure(|config| {
            config.servers.truncate(3);
            config.namespaces.push(namespace(DEFAULT_NAMESPACE, 2, 3));
        })
        .await;
    coordinators.start_all().await;
    let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, KEYS);
    let moves = async {
        let mut lease = 0;
        for _ in 0..ROUNDS {
            let point = points[below(points.len() as u64) as usize];
            let leader = coordinators.wait_leader(lease, LIMIT).await?;
            let steady = coordinators.wait_status(LIMIT, "a leader of each shard", is_steady);
            steady.await?;
            workload.wait_for_puts(LIMIT).await?;
            forget(&coordinators, spare).await?;

            let joins = spare;
            let others: Vec<_> = (0..cluster.len()).filter(|i| *i != joins).collect();
            let leaves = others[below(others.len() as u64) as usize];
            let name = cluster.machine(leaves).name();
            let (at, before) = (name.clone(), coordinators.status().await);
            let hold = coordinators.hold(leader, move |step| point.is_at(step, &at, &before));
            let joining = coordinators.data_server(joins);
            coordinators
                .configure(|config| {
                    config
                        .servers
                        .retain(|server| server.name_or_default() != name);
                    config.servers.push(joining);
                    config.annotations.remove(CONFIRMED);
                })
                .await;
            let reached = hold.reached(LIMIT).await;
            reached.map_err(|failure| format!("{point:?}: {failure}"))?;
            lease = coordinators.leases();
            let down = [Some(joins), Some(leaves), None][below(3) as usize];
            if let Some(down) = down {
                oxia_rt::sleep(FILES).await;
                cluster.kill(down);
            }
            let loss = losses[below(losses.len() as u64) as usize];
            coordinators.lose(leader, hold, loss, LIMIT).await?;

            if down == Some(joins) {
                sleep_up_to(Duration::from_secs(60)).await;
                cluster.start(joins).await.expect("the server starts again");
            }
            let drained = coordinators.wait_status(LIMIT, "the drain", |status| {
                state_of(status, &name) == Some(DataServerState::DATA_SERVER_STATE_DRAINED)
            });
            let drained = drained.await;
            drained.map_err(|failure| {
                format!("{loss:?} at {point:?}, with {down:?} down: {failure}")
            })?;
            if down == Some(leaves) {
                cluster
                    .start(leaves)
                    .await
                    .expect("the server starts again");
            }
            spare = leaves;
        }
        Ok::<_, String>(())
    };
    let mut failures = Vec::new();
    failures.extend(workload.during(moves).await.err());
    failures.extend(coordinators.verify(&workload, LIMIT).await);
    failures
}

/// Removes a data server, and puts it back as the coordinator is at one of `points`, [`ROUNDS`] times. The coordinator
/// can lose the leadership there.
async fn bring_back_data_servers(points: Vec<Point>) -> Vec<String> {
    let cluster = Cluster::for_coordinators(4);
    cluster.start_all().await.expect("the servers start");
    let coordinators = Coordinators::new(&cluster, 2).await;
    // A shard that every data server has keeps a drain from ending, after which none could come back
    let everywhere = namespace("everywhere", 1, cluster.len() as u32);
    coordinators
        .configure(|config| {
            config.namespaces.push(namespace(DEFAULT_NAMESPACE, 4, 3));
            config.namespaces.push(everywhere);
        })
        .await;
    coordinators.start_all().await;
    let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, KEYS);
    let moves = async {
        let mut lease = 0;
        for _ in 0..ROUNDS {
            let point = points[below(points.len() as u64) as usize];
            let leader = coordinators.wait_leader(lease, LIMIT).await?;
            let steady = coordinators.wait_status(LIMIT, "a leader of each shard", is_steady);
            steady.await?;
            workload.wait_for_puts(LIMIT).await?;

            let leaves = coordinators.data_server(below(cluster.len() as u64) as usize);
            let name = leaves.name_or_default().to_owned();
            let (at, before) = (name.clone(), coordinators.status().await);
            let hold = coordinators.hold(leader, move |step| point.is_at(step, &at, &before));
            let is_other = |server: &DataServerIdentity| server.name_or_default() != name;
            coordinators
                .configure(|config| config.servers.retain(is_other))
                .await;
            let reached = hold.reached(LIMIT).await;
            reached.map_err(|failure| format!("{point:?}: {failure}"))?;
            coordinators
                .configure(|config| config.servers.push(leaves))
                .await;
            let losses = [Loss::Killed, Loss::Paused, Loss::Misled];
            let loss = losses.get(below(losses.len() as u64 + 1) as usize);
            match loss {
                Some(loss) => {
                    lease = coordinators.leases();
                    coordinators.lose(leader, hold, *loss, LIMIT).await?;
                }
                None => drop(hold),
            }

            let is_back = |status: &ClusterStatus| {
                let has_shard = |(_, shard): (i64, &ShardMetadata)| {
                    let mut members = shard.ensemble.iter();
                    members.any(|member| member.name_or_default() == name)
                };
                // More than the one that never left
                state_of(status, &name) == Some(DataServerState::DATA_SERVER_STATE_RUNNING)
                    && shards(status).filter(|shard| has_shard(*shard)).count() > 1
                    && is_steady(status)
            };
            let back = coordinators.wait_status(LIMIT, "the data server", is_back);
            back.await
                .map_err(|failure| format!("{loss:?} at {point:?}: {failure}"))?;
        }
        workload.wait_for_puts(LIMIT).await
    };
    let mut failures = Vec::new();
    failures.extend(workload.during(moves).await.err());
    failures.extend(coordinators.verify(&workload, LIMIT).await);
    failures
}

/// Confirms the drain of data server `i`, if it left the cluster, which can have it again then.
async fn forget(coordinators: &Coordinators<'_>, i: usize) -> Result<(), String> {
    let name = coordinators.data_server(i).name_or_default().to_owned();
    if !coordinators.status().await.data_servers.contains_key(&name) {
        return Ok(());
    }
    coordinators
        .configure(|config| {
            let _ = config
                .annotations
                .insert(CONFIRMED.to_owned(), name.clone());
        })
        .await;
    let forgotten = coordinators.wait_status(LIMIT, "the end of a drain", |status| {
        !status.data_servers.contains_key(&name)
    });
    forgotten.await
}

async fn sleep_up_to(limit: Duration) {
    oxia_rt::sleep(Duration::from_millis(below(limit.as_millis() as u64))).await;
}
