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

//! Scenarios of the data servers that fail under a coordinator (docs/rust/5-testing.md §5): one that restarts, that
//! closes, that is gone for long, or that is cut off, while clients write.

#![cfg(compio_sim)]

use std::time::Duration;

use compio_sim::net::{self, Group};
use compio_sim::rand::{below, chance};
use oxia_integration::{
    Cluster, Coordinators, Method, Step, Workload, is_steady, namespace, scenario,
};
use oxia_proto::DEFAULT_NAMESPACE;

/// How long each thing that a scenario waits for may take: a data server that is back is tried again after a minute at
/// most.
const LIMIT: Duration = Duration::from_secs(300);

const KEYS: usize = 4;

/// How a data server goes away.
#[derive(Clone, Copy, Debug)]
enum End {
    /// It says that it doesn't serve any more, then its connections end.
    Closed,
    /// Its process is killed: its connections end at once.
    Killed,
    // A power loss (`Cluster::crash`) comes back once the data server keeps a new database in one: oxia#2551
}

/// Whom a data server can't reach any more, without any connection that ends.
#[derive(Clone, Copy, Debug)]
enum CutOff {
    /// Anybody.
    All,
    /// The coordinator: the clients and the other data servers still reach it, also once another one leads its shards.
    Coordinator,
    /// One of the other data servers.
    DataServer,
}

/// The data server that leads a shard restarts before a probe finds out: it answers again, and leads nothing any more.
#[test]
fn test_data_server_restarts_at_once() {
    scenario("test_data_server_restarts_at_once", || async move {
        let cluster = Cluster::for_coordinators(3);
        let coordinators = start(&cluster).await;
        let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, KEYS);
        let restarts = async {
            for _ in 0..8 {
                let leader = leader_of_a_shard(&coordinators, &workload).await?;
                sleep_up_to(Duration::from_secs(3)).await;
                cluster.kill(leader);
                sleep_up_to(Duration::from_millis(20)).await;
                cluster
                    .start(leader)
                    .await
                    .expect("the server starts again");
                let puts = workload.wait_for_puts(LIMIT).await;
                puts.map_err(|failure| format!("server-{leader} restarted: {failure}"))?;
            }
            Ok::<_, String>(())
        };
        let mut failures = Vec::new();
        failures.extend(workload.during(restarts).await.err());
        failures.extend(coordinators.verify(&workload, LIMIT).await);
        failures
    });
}

/// A data server ends, in each way, and is back at once or after a long time: the others take the writes meanwhile, and
/// it catches up with them.
#[test]
fn test_data_server_is_gone_for_a_while() {
    scenario("test_data_server_is_gone_for_a_while", || async move {
        let cluster = Cluster::for_coordinators(3);
        let coordinators = start(&cluster).await;
        let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, KEYS);
        let ends = async {
            for end in [End::Closed, End::Killed] {
                let leader = leader_of_a_shard(&coordinators, &workload).await?;
                match end {
                    End::Closed => cluster.close(leader).await,
                    End::Killed => cluster.kill(leader),
                }
                let puts = workload.wait_for_puts(LIMIT).await;
                puts.map_err(|failure| format!("{end:?} server-{leader}: {failure}"))?;
                let limit = if chance(0.5) { 5 } else { 120 };
                sleep_up_to(Duration::from_secs(limit)).await;
                cluster
                    .start(leader)
                    .await
                    .expect("the server starts again");
            }
            Ok::<_, String>(())
        };
        let mut failures = Vec::new();
        failures.extend(workload.during(ends).await.err());
        failures.extend(coordinators.verify(&workload, LIMIT).await);
        failures
    });
}

/// The data server that leads a shard is cut off, without any connection that ends, from each of those that it needs.
/// The others take the writes, and what it still answers is never lost.
#[test]
fn test_data_server_is_cut_off() {
    scenario("test_data_server_is_cut_off", || async move {
        let cluster = Cluster::for_coordinators(3);
        let coordinators = start(&cluster).await;
        let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, KEYS);
        let cuts = async {
            for cut_off in [CutOff::All, CutOff::Coordinator, CutOff::DataServer] {
                let leader = leader_of_a_shard(&coordinators, &workload).await?;
                let other = (leader + 1 + below(cluster.len() as u64 - 1) as usize) % cluster.len();
                let others: Group = match cut_off {
                    CutOff::All => Group::all(),
                    CutOff::Coordinator => coordinators.machine(0).into(),
                    CutOff::DataServer => cluster.machine(other).into(),
                };
                net::partition(cluster.machine(leader), others.clone());
                // Also one that heals before the coordinator gives it up
                sleep_up_to(Duration::from_secs(30)).await;
                if chance(0.5) {
                    let puts = workload.wait_for_puts(LIMIT).await;
                    puts.map_err(|failure| {
                        format!("server-{leader} cut off from {cut_off:?}: {failure}")
                    })?;
                }
                net::heal(cluster.machine(leader), others);
            }
            Ok::<_, String>(())
        };
        let mut failures = Vec::new();
        failures.extend(workload.during(cuts).await.err());
        failures.extend(coordinators.verify(&workload, LIMIT).await);
        failures
    });
}

/// The leader of a shard dies, and the data server that is elected is cut off before it hears that it leads: from the
/// coordinator, which elects again, or from one of its followers, without which it leads.
#[test]
fn test_next_leader_is_cut_off() {
    scenario("test_next_leader_is_cut_off", || async move {
        let cluster = Cluster::for_coordinators(3);
        let coordinators = start(&cluster).await;
        let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, KEYS);
        let cuts = async {
            for cut_off in [CutOff::Coordinator, CutOff::DataServer] {
                let leader = leader_of_a_shard(&coordinators, &workload).await?;
                let is_elected = |step: Step<'_>| matches!(step, Step::Call(call) if call.method == Method::BecomeLeader);
                let hold = coordinators.hold(0, is_elected);
                cluster.kill(leader);
                hold.reached(LIMIT).await?;
                let calls = coordinators.calls();
                let mut elections = calls.iter().rev();
                let election = elections.find(|call| call.method == Method::BecomeLeader);
                let name = &election.expect("it is held at one").data_server;
                let elected = (0..cluster.len()).find(|i| cluster.machine(*i).name() == *name);
                let elected = elected.expect("a data server of the cluster");
                // The one that is down makes no quorum with it
                let other = cluster.len() - leader - elected;
                let others: Group = match cut_off {
                    CutOff::Coordinator => coordinators.machine(0).into(),
                    _ => cluster.machine(other).into(),
                };
                net::partition(cluster.machine(elected), others.clone());
                drop(hold);
                sleep_up_to(Duration::from_secs(10)).await;
                cluster
                    .start(leader)
                    .await
                    .expect("the server starts again");
                let puts = workload.wait_for_puts(LIMIT).await;
                puts.map_err(|failure| {
                    format!("server-{elected} is elected, cut off from {cut_off:?}: {failure}")
                })?;
                net::heal(cluster.machine(elected), others);
                if matches!(cut_off, CutOff::Coordinator) {
                    // The call to lead can still come through, and leave an entry of its term in the log. The leader of
                    // the next term refuses such a member, and only one more election takes it in: oxia#2269
                    sleep_up_to(Duration::from_secs(10)).await;
                    for i in [leader, other] {
                        cluster.kill(i);
                        cluster.start(i).await.expect("the server starts again");
                        let puts = workload.wait_for_puts(LIMIT).await;
                        puts.map_err(|failure| format!("server-{i} restarted: {failure}"))?;
                    }
                }
            }
            Ok::<_, String>(())
        };
        let mut failures = Vec::new();
        failures.extend(workload.during(cuts).await.err());
        failures.extend(coordinators.verify(&workload, LIMIT).await);
        failures
    });
}

/// Starts the data servers of `cluster` and their coordinator, with a namespace of two shards.
async fn start(cluster: &Cluster) -> Coordinators<'_> {
    cluster.start_all().await.expect("the servers start");
    let coordinators = Coordinators::new(cluster, 1).await;
    coordinators
        .configure(|config| config.namespaces.push(namespace(DEFAULT_NAMESPACE, 2, 3)))
        .await;
    coordinators.start_all().await;
    coordinators
}

/// The number of the data server that leads one of the shards, once every one has a leader that takes writes.
async fn leader_of_a_shard(
    coordinators: &Coordinators<'_>,
    workload: &Workload<'_>,
) -> Result<usize, String> {
    workload.wait_for_puts(LIMIT).await?;
    let steady = coordinators.wait_status(LIMIT, "a leader of each shard", is_steady);
    steady.await?;
    // At once: the coordinator can move a leader after that, and none is stored meanwhile
    let status = coordinators.status().await;
    let shards = &status.namespaces[DEFAULT_NAMESPACE].shards;
    let shard = shards.values().nth(below(shards.len() as u64) as usize);
    Ok(coordinators.number(&shard.expect("checked: one of them").leader))
}

async fn sleep_up_to(limit: Duration) {
    oxia_rt::sleep(Duration::from_millis(below(limit.as_millis() as u64))).await;
}
