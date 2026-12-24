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

//! Scenarios of the crashes and the disk faults of the WAL
//! (docs/rust/5-testing.md §5): fanwal's recovery, its trims and snapshots,
//! and a full disk.

#![cfg(compio_sim)]

use oxia_dsdp::wal::{DEFAULT_SEGMENT_SIZE, RETAIN_SIZE};
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::time::Duration;

use compio_sim::fs::{DiskOp, OpFilter};
use compio_sim::net::{self, Group};
use oxia_integration::{
    Client, Cluster, Coordinator, DATABASE_DIR, History, WAL_DIR, check_history, costly_scenario,
    counter, join, join_all, scenario, wait_caught_up,
};
use oxia_rt::Runtime;

const CATCH_UP: Duration = Duration::from_secs(120);

const KV_READ_ERRORS: &str = "oxia_server_kv_read_errors_count_total";

/// How long the reads of the WAL fail. fanwal counts no read error: a read
/// that its cache serves doesn't reach the disk.
const WAL_FAULT: Duration = Duration::from_secs(12 * 60);

const MIB: usize = 1024 * 1024;

/// The writes of a MiB that fill a segment of the log and the bytes that it
/// keeps after it, and a few more: the leader trims that segment.
const TRIMMED_MIB: usize = ((DEFAULT_SEGMENT_SIZE + RETAIN_SIZE) as usize) / MIB + 6;

const PADS: usize = 5;

#[test]
fn test_leader_retries_the_apply_whose_wal_read_fails_past_retention() {
    costly_scenario(
        "test_leader_retries_the_apply_whose_wal_read_fails_past_retention",
        |runtime| async move {
            let cores = NonZeroUsize::new(2).expect("2 is not 0");
            let cluster = Cluster::new(3, cores);
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            for i in 0..cluster.len() {
                cluster.start(i).await.expect("a server starts");
            }
            let leader = coordinator.elect_and_add_followers().await;
            let large = vec![b'v'; MIB];
            let written = client.write(leader, "k", &large).await;
            history.record("k", &large, &written);
            cluster
                .restart_all()
                .await
                .expect("the servers start again");
            let leader = coordinator.elect_and_add_followers().await;

            let disk = cluster.disk(leader);
            let db_reads = OpFilter::any().under(DATABASE_DIR).kinds([DiskOp::Read]);
            let wal_reads = OpFilter::any().under(WAL_DIR).kinds([DiskOp::Read]);
            let kv_errors = counter(KV_READ_ERRORS);
            for n in 1..=1000 {
                disk.fail_at(n, libc::EIO, db_reads.clone());
            }
            let mut writes: Vec<Pin<Box<dyn Future<Output = _>>>> =
                vec![Box::pin(client.write(leader, "k", b"v1"))];
            for n in 0..PADS {
                let (runtime, client) = (&runtime, &client);
                writes.push(Box::pin(async move {
                    wait_for(runtime, || counter(KV_READ_ERRORS) > kv_errors).await;
                    client
                        .write(leader, &format!("pad-{n}"), &vec![b'p'; MIB])
                        .await
                }));
            }
            let faults = async {
                let appended = async || {
                    let status = coordinator.check_status(leader).await;
                    status.is_ok_and(|status| status.commit_offset > PADS as i64)
                };
                while !appended().await {
                    runtime.sleep(Duration::from_millis(100)).await;
                }
                disk.fail_at(1, libc::EIO, wal_reads.clone());
                runtime.sleep(WAL_FAULT).await;
                disk.stop_failing();
            };
            let (written, ()) = join(join_all(writes), faults).await;

            let mut failures = Vec::new();
            for (n, written) in written.iter().enumerate() {
                let (key, value) = match n {
                    0 => ("k".to_owned(), b"v1".to_vec()),
                    n => (format!("pad-{}", n - 1), vec![b'p'; MIB]),
                };
                history.record(&key, &value, written);
                let applied = async {
                    while client.get(leader, &key).await.ok().flatten().as_ref() != Some(&value) {
                        runtime.sleep(Duration::from_millis(100)).await;
                    }
                };
                if runtime.timeout(CATCH_UP, applied).await.is_err() {
                    failures.push(format!(
                        "{key} isn't applied {CATCH_UP:?} after the disk heals"
                    ));
                }
            }
            let kv_errors = counter(KV_READ_ERRORS) - kv_errors;
            if kv_errors < 2 {
                failures.push(format!("{kv_errors} applies failed, not a retry's"));
            }
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}

/// The writes in flight while a server crashes.
const IN_FLIGHT: usize = 20;

/// The leader's machine loses power while its appends are in flight: what its
/// disk didn't sync is lost or torn. Its log recovers, dropping a damaged tail
/// past the commit offset of its database, and it comes back as a follower:
/// every acknowledged write survives.
#[test]
fn test_wal_survives_a_leader_crash_mid_append() {
    scenario(
        "test_wal_survives_a_leader_crash_mid_append",
        |runtime| async move { crash_mid_append(&runtime, |leader| leader).await },
    );
}

/// A follower's machine loses power while the leader streams to it: the tail
/// of its log that it didn't sync, past what a quorum committed, may be torn.
/// Its log recovers, and it catches up with the leader.
#[test]
fn test_wal_survives_a_follower_crash_mid_append() {
    scenario(
        "test_wal_survives_a_follower_crash_mid_append",
        |runtime| async move { crash_mid_append(&runtime, |leader| (leader + 1) % 3).await },
    );
}

async fn crash_mid_append(runtime: &Runtime, crashed: impl Fn(usize) -> usize) -> Vec<String> {
    let cluster = Cluster::new(3, NonZeroUsize::new(2).expect("2 is not 0"));
    let coordinator = Coordinator::new(&cluster);
    let client = Client::new(&cluster);
    let mut history = History::new();
    for i in 0..cluster.len() {
        cluster.start(i).await.expect("a server starts");
    }
    let leader = coordinator.elect_and_add_followers().await;
    let server = crashed(leader);
    // Acknowledged before the crash: what must survive it
    for n in 0..3 {
        let key = format!("before-{n}");
        let written = client.write(leader, &key, b"b").await;
        history.record(&key, b"b", &written);
    }
    let value = vec![b'v'; 64 * 1024];
    let writes: Vec<Pin<Box<dyn Future<Output = _>>>> = (0..IN_FLIGHT)
        .map(|n| {
            let (client, value) = (&client, &value);
            Box::pin(async move { client.write(leader, &format!("k{n}"), value).await })
                as Pin<Box<dyn Future<Output = _>>>
        })
        .collect();
    let crash = async {
        let delay = Duration::from_millis(1 + runtime.random_below(50));
        runtime.sleep(delay).await;
        cluster.crash(server);
    };
    let (written, ()) = join(join_all(writes), crash).await;
    for (n, written) in written.iter().enumerate() {
        history.record(&format!("k{n}"), &value, written);
    }
    cluster
        .start(server)
        .await
        .expect("the crashed server starts");
    let leader = coordinator.elect_and_add_followers().await;

    let mut failures = Vec::new();
    if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
        failures.extend(caught_up);
    }
    failures.extend(check_history(&client, &history, leader).await);
    failures
}

/// A follower that falls behind a log that the leader trimmed gets a snapshot,
/// which deletes its log, and crashes once it installed it: its log starts
/// again after the snapshot, and it catches up.
#[test]
fn test_wal_restarts_after_a_snapshot_install() {
    costly_scenario(
        "test_wal_restarts_after_a_snapshot_install",
        |runtime| async move {
            let cluster = Cluster::new(3, NonZeroUsize::new(2).expect("2 is not 0"));
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            for i in 0..cluster.len() {
                cluster.start(i).await.expect("a server starts");
            }
            let leader = coordinator.elect_and_add_followers().await;
            let follower = (leader + 1) % cluster.len();
            let others = (0..cluster.len())
                .filter(|i| *i != follower)
                .fold(Group::outside(), |others, i| others.and(cluster.machine(i)));
            net::partition(cluster.machine(follower), others);
            let trims = counter(TRIMS);
            let value = vec![b'b'; MIB];
            // More than a segment, which the leader trims once RETAIN_SIZE of
            // applied entries follow it
            for n in 0..TRIMMED_MIB {
                let key = format!("big-{n}");
                let written = client.write(leader, &key, &value).await;
                history.record(&key, &value, &written);
            }
            wait_for(&runtime, || counter(TRIMS) > trims).await;
            let snapshots = counter(SNAPSHOTS);
            net::heal_all();
            wait_for(&runtime, || counter(SNAPSHOTS) > snapshots).await;
            cluster.crash(follower);
            cluster
                .start(follower)
                .await
                .expect("the crashed follower starts");
            let leader = coordinator.elect_and_add_followers().await;
            for n in 0..3 {
                let key = format!("after-{n}");
                let written = client.write(leader, &key, b"a").await;
                history.record(&key, b"a", &written);
            }

            let mut failures = Vec::new();
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}

/// The leader's disk has no room for the next segment of its log: the writes
/// that need it fail, and the log drops the entries appended after them, and
/// goes on once the disk has room again. Every acknowledged write survives.
#[test]
fn test_wal_goes_on_after_a_full_disk() {
    costly_scenario("test_wal_goes_on_after_a_full_disk", |runtime| async move {
        let cluster = Cluster::new(3, NonZeroUsize::new(2).expect("2 is not 0"));
        let coordinator = Coordinator::new(&cluster);
        let client = Client::new(&cluster);
        let mut history = History::new();
        for i in 0..cluster.len() {
            cluster.start(i).await.expect("a server starts");
        }
        let leader = coordinator.elect_and_add_followers().await;
        let disk = cluster.disk(leader);
        // A segment is made at its size, the first operation that takes room
        let sizes = OpFilter::any().under(WAL_DIR).kinds([DiskOp::Truncate]);
        let errors = counter(APPEND_ERRORS);
        // Every one, as a full disk: fanwal makes a segment again
        for n in 1..=1000 {
            disk.fail_at(n, libc::ENOSPC, sizes.clone());
        }
        let value = vec![b'f'; MIB];
        let mut failed = 0;
        // Past two segments: fanwal makes the next one ahead of the roll-over
        for n in 0..135 {
            let key = format!("full-{n}");
            let written = client.write(leader, &key, &value).await;
            failed += usize::from(written.is_err());
            history.record(&key, &value, &written);
        }
        disk.stop_failing();
        let written = client.write(leader, "after", b"a").await;
        history.record("after", b"a", &written);

        let mut failures = Vec::new();
        if failed == 0 || counter(APPEND_ERRORS) == errors {
            failures.push(format!(
                "no write failed for the full disk ({failed} failed)"
            ));
        }
        if let Err(status) = &written {
            failures.push(format!(
                "the write after the disk has room failed: {status}"
            ));
        }
        runtime.sleep(Duration::from_secs(1)).await;
        if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
            failures.extend(caught_up);
        }
        failures.extend(check_history(&client, &history, leader).await);
        failures
    });
}

/// The disks of a follower, then of the leader, fail a write of their logs:
/// fanwal fails the writes in flight, which the shard drops, and recovers the
/// log by itself. The same leader goes on without a new term: every
/// acknowledged write survives.
#[test]
fn test_wal_goes_on_after_a_write_error() {
    scenario(
        "test_wal_goes_on_after_a_write_error",
        |runtime| async move {
            let cluster = Cluster::new(3, NonZeroUsize::new(2).expect("2 is not 0"));
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            for i in 0..cluster.len() {
                cluster.start(i).await.expect("a server starts");
            }
            let leader = coordinator.elect_and_add_followers().await;
            let follower = (leader + 1) % cluster.len();
            let writes = OpFilter::any().under(WAL_DIR).kinds([DiskOp::Write]);
            for (server, key) in [(follower, "follower-fails"), (leader, "leader-fails")] {
                cluster.disk(server).fail_at(1, libc::EIO, writes.clone());
                let written = client.write(leader, key, b"v").await;
                history.record(key, b"v", &written);
            }
            for server in [leader, follower] {
                cluster.disk(server).stop_failing();
            }
            // The writes that the failed ones dropped fail too, until the leader
            // has rewound: a client writes again
            let mut written = client.write(leader, "after", b"a").await;
            for _ in 0..50 {
                if written.is_ok() {
                    break;
                }
                history.record("after", b"a", &written);
                runtime.sleep(Duration::from_millis(100)).await;
                written = client.write(leader, "after", b"a").await;
            }
            history.record("after", b"a", &written);

            let mut failures = Vec::new();
            if let Err(status) = &written {
                failures.push(format!("the write after the recovery failed: {status}"));
            }
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}

const TRIMS: &str = "fanwal_trims_total";

const SNAPSHOTS: &str = "oxia_server_snapshots_completed_count_total";

const APPEND_ERRORS: &str = "fanwal_append_errors_total";

async fn wait_for(runtime: &Runtime, done: impl Fn() -> bool) {
    while !done() {
        runtime.sleep(Duration::from_millis(100)).await;
    }
}
