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

//! Scenarios of the races of the replication (docs/rust/5-testing.md §5),
//! reached through the schedule, a disk that holds an operation, crashes and
//! partitions.

#![cfg(compio_sim)]

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::time::Duration;

use compio_sim::fs::{DiskOp, OpFilter};
use compio_sim::net::{self, Group};
use oxia_dataserver::option::Options;
use oxia_integration::{
    Client, Cluster, Coordinator, DATABASE_DIR, History, WAL_DIR, check_history, costly_scenario,
    counter, join, join_all, scenario, wait_caught_up,
};
use oxia_proto::replication::ServingStatus;
use oxia_rt::Runtime;

const CATCH_UP: Duration = Duration::from_secs(120);

const HOLD: Duration = Duration::from_secs(10);

#[test]
fn test_leader_fenced_while_it_applies_a_committed_put_acknowledges_it() {
    scenario(
        "test_leader_fenced_while_it_applies_a_committed_put_acknowledges_it",
        |runtime| async move {
            let cluster = Cluster::new(3, NonZeroUsize::new(2).expect("2 is not 0"));
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            for i in 0..cluster.len() {
                cluster.start(i).await.expect("a server starts");
            }
            let leader = coordinator.elect_and_add_followers().await;
            let large = vec![b'v'; 1024 * 1024];
            let written = client.write(leader, "k", &large).await;
            history.record("k", &large, &written);
            cluster
                .restart_all()
                .await
                .expect("the servers start again");
            let leader = coordinator.elect_and_add_followers().await;

            let disk = cluster.disk(leader);
            let reads = OpFilter::any().under(DATABASE_DIR).kinds([DiskOp::Read]);
            let reads_before = disk.ops(&reads);
            disk.pause_at(1, HOLD, reads.clone());
            let held = runtime.now();
            let put = async {
                let written = client.write(leader, "k", b"v1").await;
                (written, runtime.now())
            };
            let fence = async {
                wait_for(&runtime, || disk.ops(&reads) > reads_before).await;
                let elected = coordinator.elect().await;
                (elected, runtime.now())
            };
            let ((written, acked_at), (elected, elected_at)) = join(put, fence).await;
            history.record("k", b"v1", &written);

            let mut failures = Vec::new();
            if let Err(status) = &written {
                failures.push(format!("the put whose apply was held failed: {status}"));
            }
            let new_leader = match elected {
                Ok(new_leader) if new_leader != leader => new_leader,
                elected => {
                    failures.push(format!(
                        "the election while the apply was held gave {elected:?}"
                    ));
                    return failures;
                }
            };
            if elected_at >= acked_at || acked_at - held < HOLD {
                failures.push(format!(
                    "the put was acknowledged {:?} after the hold, {:?} after the election ended, \
                     not once the held apply ended",
                    acked_at - held,
                    acked_at - elected_at,
                ));
            }
            for i in (0..cluster.len()).filter(|i| *i != new_leader) {
                if let Err(status) = coordinator.add_follower_with_retries(i).await {
                    failures.push(format!("server {i} doesn't follow: {status}"));
                }
            }
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, new_leader).await);
            failures
        },
    );
}

#[test]
fn test_followers_learn_the_commit_offset_with_the_next_entry_or_alone() {
    scenario(
        "test_followers_learn_the_commit_offset_with_the_next_entry_or_alone",
        |runtime| async move {
            let cluster = Cluster::new(3, NonZeroUsize::new(2).expect("2 is not 0"));
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            for i in 0..cluster.len() {
                cluster.start(i).await.expect("a server starts");
            }
            let leader = coordinator.elect_and_add_followers().await;
            let values: Vec<_> = (0..20).map(|n| (format!("k{n}"), format!("{n}"))).collect();
            let burst: Vec<Pin<Box<dyn Future<Output = _>>>> = values
                .iter()
                .map(|(key, value)| -> Pin<Box<dyn Future<Output = _>>> {
                    Box::pin(client.write(leader, key, value.as_bytes()))
                })
                .collect();
            for ((key, value), written) in values.iter().zip(join_all(burst).await) {
                history.record(key, value.as_bytes(), &written);
            }
            let written = client.write(leader, "lone", b"last").await;
            history.record("lone", b"last", &written);

            let mut failures = Vec::new();
            let head = match coordinator.check_status(leader).await {
                Ok(status) => status.head_offset,
                Err(status) => return vec![format!("leader {leader} answers {status}")],
            };
            for i in (0..cluster.len()).filter(|i| *i != leader) {
                let committed = async {
                    loop {
                        match coordinator.check_status(i).await {
                            Ok(status)
                                if status.status == ServingStatus::FOLLOWER
                                    && status.commit_offset == head =>
                            {
                                return;
                            }
                            _ => runtime.sleep(Duration::from_millis(10)).await,
                        }
                    }
                };
                if runtime.timeout(CATCH_UP, committed).await.is_err() {
                    failures.push(format!(
                        "follower {i} never learns the commit offset {head}"
                    ));
                }
            }
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}

async fn wait_for(runtime: &Runtime, done: impl Fn() -> bool) {
    while !done() {
        runtime.sleep(Duration::from_millis(100)).await;
    }
}

#[test]
fn test_follower_whose_leader_crashes_once_its_snapshot_installs_doesnt_follow() {
    costly_scenario(
        "test_follower_whose_leader_crashes_once_its_snapshot_installs_doesnt_follow",
        |runtime| async move {
            let cores = NonZeroUsize::new(2).expect("2 is not 0");
            let cluster = Cluster::with_options(3, cores, short_retention);
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            for i in 0..cluster.len() {
                cluster.start(i).await.expect("a server starts");
            }
            let leader = coordinator.elect_and_add_followers().await;
            let follower = (leader + 1) % cluster.len();
            put_small(&client, leader, 5, &mut history).await;
            let head = lag_behind_trimmed_log(
                &runtime,
                &cluster,
                &coordinator,
                &client,
                leader,
                follower,
                &mut history,
            )
            .await;
            let (leader, ()) = join(coordinator.elect_with_retries(), async {
                runtime.sleep(Duration::from_secs(5)).await;
                net::heal_all();
            })
            .await;

            let disk = cluster.disk(follower);
            let opens = OpFilter::any().under(DATABASE_DIR).kinds([DiskOp::Lock]);
            let opens_before = disk.ops(&opens);
            disk.pause_at(1, HOLD, opens.clone());
            let (added, ()) = join(coordinator.add_follower_with_retries(follower), async {
                wait_for(&runtime, || disk.ops(&opens) > opens_before).await;
                cluster.crash(leader);
            })
            .await;
            runtime.sleep(HOLD + Duration::from_secs(1)).await;

            let mut failures = Vec::new();
            if let Err(status) = added {
                failures.push(format!("the follower wasn't added: {status}"));
            }
            match coordinator.check_status(follower).await {
                Ok(status)
                    if status.term == coordinator.term()
                        && status.status != ServingStatus::FOLLOWER
                        && status.commit_offset >= head => {}
                status => failures.push(format!(
                    "the follower whose snapshot answer failed has {:?}, not the snapshot up to {head} \
                     without following in term {}",
                    status.map(|status| (status.term, status.status, status.commit_offset)),
                    coordinator.term()
                )),
            }
            cluster
                .start(leader)
                .await
                .expect("the crashed leader starts");
            let leader = coordinator.elect_and_add_followers().await;
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}

#[test]
fn test_follower_discards_the_entries_it_read_before_a_snapshot_installs() {
    costly_scenario(
        "test_follower_discards_the_entries_it_read_before_a_snapshot_installs",
        |runtime| async move {
            let cores = NonZeroUsize::new(2).expect("2 is not 0");
            let cluster = Cluster::with_options(3, cores, short_retention);
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            for i in 0..cluster.len() {
                cluster.start(i).await.expect("a server starts");
            }
            let leader = coordinator.elect_and_add_followers().await;
            let follower = (leader + 1) % cluster.len();
            put_small(&client, leader, APPLIED as usize, &mut history).await;
            let pad = vec![b'p'; MIB];
            for n in 0..SEALING_PADS {
                let key = format!("pad-{n}");
                let written = client.write(leader, &key, &pad).await;
                history.record(&key, &pad, &written);
            }
            cluster.kill(follower);

            let disk = cluster.disk(follower);
            let reads = OpFilter::any().under(WAL_DIR).kinds([DiskOp::Read]);
            let reads_before = disk.ops(&reads);
            for n in 1..=SLOW_READS {
                disk.pause_at(n, SLOW_READ, reads.clone());
            }
            cluster
                .start(follower)
                .await
                .expect("the crashed follower starts");
            wait_for(&runtime, || disk.ops(&reads) > reads_before + 2).await;
            let head = lag_behind_trimmed_log(
                &runtime,
                &cluster,
                &coordinator,
                &client,
                leader,
                follower,
                &mut history,
            )
            .await;
            let snapshots = counter(SNAPSHOTS);
            let reading = disk.ops(&reads);
            net::heal_all();
            wait_for(&runtime, || counter(SNAPSHOTS) > snapshots).await;
            let read_since = disk.ops(&reads) - reading;
            disk.stop_failing();

            let mut failures = Vec::new();
            if read_since == 0 {
                failures.push(
                    "the follower had read all its entries before the snapshot came".to_owned(),
                );
            }
            match coordinator.check_status(follower).await {
                Ok(status) if status.commit_offset >= head => {}
                status => failures.push(format!(
                    "the follower is at {:?} after the snapshot up to {head}",
                    status.map(|status| status.commit_offset)
                )),
            }
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}

const SNAPSHOTS: &str = "oxia_server_snapshots_completed_count_total";

const APPLIED: u64 = 50;

const SEALING_PADS: usize = 3;

const SLOW_READS: u64 = 100;

const SLOW_READ: Duration = Duration::from_secs(20);

const MIB: usize = 1024 * 1024;

fn short_retention(options: &mut Options) {
    options.storage.wal.retention = oxia_config::Duration::from_secs(60);
    small_cache(options);
}

fn small_cache(options: &mut Options) {
    options.storage.wal.cache_size_mb = 1;
}

async fn put_small(client: &Client<'_>, leader: usize, count: usize, history: &mut History) {
    for n in 0..count {
        let (key, value) = (format!("small-{n}"), format!("{n}"));
        let written = client.write(leader, &key, value.as_bytes()).await;
        history.record(&key, value.as_bytes(), &written);
    }
}

async fn lag_behind_trimmed_log(
    runtime: &Runtime,
    cluster: &Cluster,
    coordinator: &Coordinator<'_>,
    client: &Client<'_>,
    leader: usize,
    follower: usize,
    history: &mut History,
) -> i64 {
    let others = (0..cluster.len())
        .filter(|i| *i != follower)
        .fold(Group::outside(), |others, i| others.and(cluster.machine(i)));
    net::partition(cluster.machine(follower), others);
    let value = vec![b'b'; MIB];
    for n in 0..70 {
        let key = format!("big-{n}");
        let written = client.write(leader, &key, &value).await;
        history.record(&key, &value, &written);
    }
    let trims = counter(TRIMS);
    runtime.sleep(Duration::from_secs(61)).await;
    let mut n = 70;
    while counter(TRIMS) <= trims {
        assert!(n < 200, "the leader didn't trim its log");
        let key = format!("big-{n}");
        let written = client.write(leader, &key, &value).await;
        history.record(&key, &value, &written);
        n += 1;
    }
    coordinator
        .check_status(leader)
        .await
        .expect("the leader answers")
        .head_offset
}

const TRIMS: &str = "oxia_server_wal_trim_count_total";
