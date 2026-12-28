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

//! Scenarios of the configuration that an operator edits (docs/rust/5-testing.md §5): namespaces that come and go, and
//! a configuration that nobody can read, while coordinators and data servers die and clients write.

#![cfg(compio_sim)]

use std::collections::BTreeSet;
use std::time::Duration;

use compio_sim::rand::{below, chance};
use oxia_integration::{
    Cluster, Coordinators, Loss, Method, Step, Workload, is_steady, namespace, scenario,
};
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, DataServerState, ShardStatus,
};

/// How long each thing that a scenario waits for may take: a lease of 15 s expires first, and a data server that is
/// back is tried again after a minute at most.
const LIMIT: Duration = Duration::from_secs(300);

const KEYS: usize = 4;

/// How many points a seed takes: each costs seconds, and the seeds together take them all.
const ROUNDS: usize = 2;

/// How long the data servers may take with the deletions that are under way. One that dies in the middle of one can't
/// delete the shard any more, as only a part of its files is left (oxia#2552): none is killed there until that is
/// repaired.
const DELETIONS: Duration = Duration::from_secs(1);

/// The namespaces that come and go together.
const NAMESPACES: [&str; 2] = ["left", "right"];

/// Where the coordinator dies, as it deletes [`NAMESPACES`].
#[derive(Clone, Copy, Debug)]
enum Point {
    /// It is stored that the shards are to be deleted, and no data server has heard of it.
    Deleting,
    /// A data server has deleted its copy of a shard.
    CopyDeleted,
    /// Before the store of the status without a shard.
    ShardDeleted,
    /// The status is stored without a namespace.
    NamespaceDeleted,
}

impl Point {
    /// Whether `step` is this point of the deletion of `shards`, those of [`NAMESPACES`].
    fn is_at(self, step: Step<'_>, shards: &BTreeSet<i64>) -> bool {
        match (self, step) {
            (Point::Deleting, Step::Stored(status)) => {
                let mut namespaces = status.namespaces.values();
                namespaces.any(|namespace| {
                    let mut shards = namespace.shards.values();
                    shards.any(|shard| shard.status == ShardStatus::Deleting)
                })
            }
            (Point::CopyDeleted, Step::Answered(call)) => {
                call.method == Method::DeleteShard && shards.contains(&call.shard)
            }
            (Point::ShardDeleted, Step::Store(status)) => !shards.is_subset(&shards_of(status)),
            (Point::NamespaceDeleted, Step::Stored(status)) => {
                let mut names = NAMESPACES.iter();
                names.any(|name| !status.namespaces.contains_key(*name))
            }
            _ => false,
        }
    }
}

/// The points of a deletion, in their order.
const DELETION: [Point; 4] = [
    Point::Deleting,
    Point::CopyDeleted,
    Point::ShardDeleted,
    Point::NamespaceDeleted,
];

/// The ids of the shards of [`NAMESPACES`].
fn shards_of(status: &ClusterStatus) -> BTreeSet<i64> {
    let namespaces = NAMESPACES.iter();
    let namespaces = namespaces.filter_map(|name| status.namespaces.get(*name));
    let shards = namespaces.flat_map(|namespace| namespace.shards.keys());
    shards.copied().collect()
}

/// The ids of the shards of [`NAMESPACES`] that aren't being deleted.
fn kept_shards(status: &ClusterStatus) -> BTreeSet<i64> {
    let namespaces = NAMESPACES.iter();
    let namespaces = namespaces.filter_map(|name| status.namespaces.get(*name));
    let shards = namespaces.flat_map(|namespace| &namespace.shards);
    let kept = shards.filter(|(_, shard)| shard.status != ShardStatus::Deleting);
    kept.map(|(id, _)| *id).collect()
}

fn add_namespaces(config: &mut ClusterConfiguration) {
    // One with replicas everywhere, and one without
    let replicas = [3, 2];
    let added = NAMESPACES.iter().zip(replicas);
    let added = added.map(|(name, replicas)| namespace(name, 2, replicas));
    config.namespaces.extend(added);
}

fn remove_namespaces(config: &mut ClusterConfiguration) {
    let is_kept = |name: &str| !NAMESPACES.contains(&name);
    config
        .namespaces
        .retain(|namespace| is_kept(&namespace.name));
}

/// The coordinator dies at any point of the deletion of two namespaces, and the next one ends it.
#[test]
fn test_coordinator_dies_in_a_deletion() {
    scenario("test_coordinator_dies_in_a_deletion", || {
        delete_namespaces(&[Loss::Killed])
    });
}

/// As [`test_coordinator_dies_in_a_deletion`], but the coordinator goes on with the deletion once the next one leads:
/// as after a pause, or as if it still led.
#[test]
fn test_overtaken_deletion() {
    scenario("test_overtaken_deletion", || {
        delete_namespaces(&[Loss::Paused, Loss::Misled])
    });
}

/// Makes two namespaces and deletes them, [`ROUNDS`] times, and the coordinator loses the leadership by one of `losses`
/// at a point of the deletion. A data server can be down for a while then, and the namespaces can be there again before
/// they are gone: with other shards than those that were being deleted.
async fn delete_namespaces(losses: &[Loss]) -> Vec<String> {
    let cluster = Cluster::for_coordinators(3);
    cluster.start_all().await.expect("the servers start");
    let coordinators = Coordinators::new(&cluster, 2).await;
    coordinators
        .configure(|config| config.namespaces.push(namespace(DEFAULT_NAMESPACE, 2, 3)))
        .await;
    coordinators.start_all().await;
    let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, KEYS);
    let deletions = async {
        let mut lease = 0;
        for _ in 0..ROUNDS {
            let point = DELETION[below(DELETION.len() as u64) as usize];
            let leader = coordinators.wait_leader(lease, LIMIT).await?;
            coordinators.configure(add_namespaces).await;
            let made = coordinators.wait_status(LIMIT, "the namespaces", |status| {
                shards_of(status).len() == 4 && is_steady(status)
            });
            made.await?;
            workload.wait_for_puts(LIMIT).await?;

            let shards = shards_of(&coordinators.status().await);
            let at = shards.clone();
            let hold = coordinators.hold(leader, move |step| point.is_at(step, &at));
            coordinators.configure(remove_namespaces).await;
            let reached = hold.reached(LIMIT).await;
            reached.map_err(|failure| format!("{point:?}: {failure}"))?;
            lease = coordinators.leases();
            let down = chance(0.5).then(|| below(cluster.len() as u64) as usize);
            if let Some(down) = down {
                oxia_rt::sleep(DELETIONS).await;
                cluster.kill(down);
            }
            let loss = losses[below(losses.len() as u64) as usize];
            coordinators.lose(leader, hold, loss, LIMIT).await?;
            let failed = |failure| format!("{loss:?} at {point:?}, with {down:?} down: {failure}");

            let is_back = chance(0.5);
            let mut deleted = BTreeSet::new();
            if is_back {
                sleep_up_to(Duration::from_secs(20)).await;
                // One whose deletion isn't stored yet can stay as it is
                deleted = &shards - &kept_shards(&coordinators.status().await);
                coordinators.configure(add_namespaces).await;
            }
            sleep_up_to(Duration::from_secs(20)).await;
            if let Some(down) = down {
                cluster.start(down).await.expect("the server starts again");
            }
            if is_back {
                let made = coordinators.wait_status(LIMIT, "the namespaces again", |status| {
                    let now = shards_of(status);
                    now.len() == 4 && now.is_disjoint(&deleted) && is_steady(status)
                });
                made.await.map_err(failed)?;
                coordinators.configure(remove_namespaces).await;
            }
            let gone = coordinators.wait_status(LIMIT, "the end of the namespaces", |status| {
                let mut names = NAMESPACES.iter();
                names.all(|name| !status.namespaces.contains_key(*name))
            });
            gone.await.map_err(failed)?;
            workload.wait_for_puts(LIMIT).await?;
        }
        Ok::<_, String>(())
    };
    let mut failures = Vec::new();
    failures.extend(workload.during(deletions).await.err());
    failures.extend(coordinators.verify(&workload, LIMIT).await);
    failures
}

/// Nobody can read the configuration any more, then the coordinator that leads dies. The next one leads with the last
/// configuration that it could read, and takes nothing away; one that never read any leaves the leadership to the
/// others. The shards still get a leader, and all goes on once someone repairs it.
#[test]
fn test_broken_configuration_takes_nothing_away() {
    scenario(
        "test_broken_configuration_takes_nothing_away",
        || async move {
            let cluster = Cluster::for_coordinators(3);
            cluster.start_all().await.expect("the servers start");
            let coordinators = Coordinators::new(&cluster, 2).await;
            coordinators
                .configure(|config| {
                    config.namespaces.push(namespace(DEFAULT_NAMESPACE, 2, 3));
                    add_namespaces(config);
                })
                .await;
            coordinators.start_all().await;
            let workload = Workload::new(&cluster, DEFAULT_NAMESPACE, KEYS);
            let broken = async {
                let leader = coordinators.wait_leader(0, LIMIT).await?;
                let steady = coordinators.wait_status(LIMIT, "a leader of each shard", |status| {
                    shards_of(status).len() == 4 && is_steady(status)
                });
                steady.await?;
                workload.wait_for_puts(LIMIT).await?;
                let shards = shards_of(&coordinators.status().await);

                coordinators.set_config_broken(true).await;
                sleep_up_to(Duration::from_secs(5)).await;
                let lease = coordinators.leases();
                coordinators.kill(leader);
                let next = coordinators.wait_leader(lease, LIMIT).await?;
                if next == leader {
                    return Err("it leads without a configuration".to_owned());
                }
                let down = below(cluster.len() as u64) as usize;
                cluster.kill(down);
                workload.wait_for_puts(LIMIT).await?;
                // It has none, and waits for one
                coordinators.start(leader).await;
                sleep_up_to(Duration::from_secs(60)).await;
                cluster.start(down).await.expect("the server starts again");
                let is_led = chance(0.5);
                if !is_led {
                    coordinators.kill(next);
                    sleep_up_to(Duration::from_secs(60)).await;
                    workload.wait_for_puts(LIMIT).await?;
                }
                let status = coordinators.status().await;
                let mut data_servers = status.data_servers.values();
                if shards_of(&status) != shards
                    || data_servers.any(|data_server| {
                        data_server.state != DataServerState::DATA_SERVER_STATE_RUNNING
                    })
                {
                    return Err(format!("the cluster lost something: {status:?}"));
                }

                // The repair comes with an edit
                let added = |config: &mut ClusterConfiguration| {
                    remove_namespaces(config);
                    config.namespaces.push(namespace("added", 1, 3));
                };
                coordinators.configure(added).await;
                coordinators.set_config_broken(false).await;
                if !is_led {
                    coordinators.start(next).await;
                }
                let repaired = coordinators.wait_status(LIMIT, "the repair", |status| {
                    status.namespaces.contains_key("added") && shards_of(status).is_empty()
                });
                repaired.await?;
                workload.wait_for_puts(LIMIT).await
            };
            let mut failures = Vec::new();
            failures.extend(workload.during(broken).await.err());
            failures.extend(coordinators.verify(&workload, LIMIT).await);
            failures
        },
    );
}

async fn sleep_up_to(limit: Duration) {
    oxia_rt::sleep(Duration::from_millis(below(limit.as_millis() as u64))).await;
}
