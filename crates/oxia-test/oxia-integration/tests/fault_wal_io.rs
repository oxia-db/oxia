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

use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::time::Duration;

use compio_sim::fs::{Disk, DiskOp, OpFilter};
use compio_sim::net::{self, Group};
use compio_sim::rand::{below, chance};
use oxia_error::ProtocolError;
use oxia_integration::{
    Client, Cluster, Coordinator, DATABASE_DIR, History, WAL_DIR, check_history, check_members,
    costly_scenario, counter, join, join_all, scenario, wait_caught_up, wait_until,
};
use oxia_proto::replication::ServingStatus;

const CATCH_UP: Duration = Duration::from_secs(120);

const KV_READ_ERRORS: &str = "oxia_server_kv_read_errors_count_total";

/// How long the reads of the WAL fail. fanwal counts no read error: a read
/// that its cache serves doesn't reach the disk.
const WAL_FAULT: Duration = Duration::from_secs(12 * 60);

const MIB: usize = 1024 * 1024;

const PADS: usize = 5;

#[test]
fn test_leader_retries_the_apply_whose_wal_read_fails_past_retention() {
    costly_scenario(
        "test_leader_retries_the_apply_whose_wal_read_fails_past_retention",
        || async move {
            let cores = NonZeroUsize::new(2).expect("2 is not 0");
            // The writes that fail to apply fill segments, which are past the retention long before they do
            let cluster = Cluster::with_config(3, cores, |config| {
                config.storage.wal.retention = "10s".parse().expect("it is a duration");
                config.storage.wal.segment_size = Some(2 * MIB as u64);
            });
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
                let client = &client;
                writes.push(Box::pin(async move {
                    let is_failing = async || counter(KV_READ_ERRORS) > kv_errors;
                    let failed = wait_until(CATCH_UP, "an apply that fails", is_failing).await;
                    failed.expect("the first write reads the database");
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
                let appended = wait_until(CATCH_UP, "the commit of the writes", appended).await;
                appended.expect("the followers take them");
                disk.fail_at(1, libc::EIO, wal_reads.clone());
                oxia_rt::sleep(WAL_FAULT).await;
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
                        oxia_rt::sleep(Duration::from_millis(100)).await;
                    }
                };
                if oxia_rt::timeout(CATCH_UP, applied).await.is_err() {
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
        || async move { crash_mid_append(|leader| leader).await },
    );
}

/// A follower's machine loses power while the leader streams to it: the tail
/// of its log that it didn't sync, past what a quorum committed, may be torn.
/// Its log recovers, and it catches up with the leader.
#[test]
fn test_wal_survives_a_follower_crash_mid_append() {
    scenario(
        "test_wal_survives_a_follower_crash_mid_append",
        || async move { crash_mid_append(|leader| (leader + 1) % 3).await },
    );
}

async fn crash_mid_append(crashed: impl Fn(usize) -> usize) -> Vec<String> {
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
        let delay = Duration::from_millis(1 + compio_sim::rand::below(50));
        oxia_rt::sleep(delay).await;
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
        || async move {
            let cores = NonZeroUsize::new(2).expect("2 is not 0");
            let cluster = Cluster::with_short_retention(3, cores);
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
            client.outgrow_segment(leader, &mut history).await;
            let snapshots = counter(SNAPSHOTS);
            net::heal_all();
            let is_sent = async || counter(SNAPSHOTS) > snapshots;
            let sent = wait_until(CATCH_UP, "the snapshot of the leader", is_sent).await;
            sent.expect("the follower needs a snapshot");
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

/// How long a follower is away: a few times as long as a log waits to look for what it can trim.
const AWAY: Duration = Duration::from_secs(30 * 60);

/// A follower that was away for less than the retention goes on from the log of the leader, though the clients
/// filled a few segments meanwhile, and the leader applied them: it gets no snapshot.
#[test]
fn test_follower_that_was_away_goes_on_from_the_log() {
    scenario(
        "test_follower_that_was_away_goes_on_from_the_log",
        || async move {
            let cores = NonZeroUsize::new(2).expect("2 is not 0");
            let cluster = Cluster::with_config(3, cores, |config| {
                config.storage.wal.segment_size = Some(MIB as u64);
            });
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            cluster.start_all().await.expect("the servers start");
            let leader = coordinator.elect_and_add_followers().await;
            let written = client.write(leader, "before", b"b").await;
            history.record("before", b"b", &written);
            if let Err(behind) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                return behind;
            }

            let follower = (leader + 1) % cluster.len();
            cluster.close(follower).await;
            let value = vec![b'a'; 200 * 1024];
            for n in 0..20 {
                let key = format!("away-{n}");
                let written = client.write(leader, &key, &value).await;
                history.record(&key, &value, &written);
            }
            oxia_rt::sleep(AWAY).await;
            let snapshots = counter(SNAPSHOTS_STARTED);
            let started = cluster.start(follower).await;
            started.expect("the follower starts again");
            // Once the leader has connected again
            let follows = async || {
                let status = coordinator.check_status(follower).await;
                status.is_ok_and(|status| status.status == ServingStatus::FOLLOWER)
            };
            if let Err(away) = wait_until(CATCH_UP, "the follower", follows).await {
                return vec![away];
            }

            let mut failures = Vec::new();
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            if counter(SNAPSHOTS_STARTED) > snapshots {
                failures.push("the follower got a snapshot".to_owned());
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures.extend(check_members(&cluster, &coordinator, &client, CATCH_UP).await);
            failures
        },
    );
}

/// The leader's disk has no room for the next segment of its log: the writes
/// that need it fail, and the log drops the entries appended after them, and
/// goes on once the disk has room again. Every acknowledged write survives.
#[test]
fn test_wal_goes_on_after_a_full_disk() {
    costly_scenario("test_wal_goes_on_after_a_full_disk", || async move {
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
        oxia_rt::sleep(Duration::from_secs(1)).await;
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
    scenario("test_wal_goes_on_after_a_write_error", || async move {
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
        let written = client.write(leader, "after", b"a").await;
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
    });
}

/// The clients that write at once, each a key of its own at a time.
const WRITERS: usize = 4;

/// The elections under their writes.
const ELECTIONS: usize = 3;

/// What the values of the clients start with, which finds them in the files of a
/// log.
const MARK: &[u8] = b"value-of-";

/// The size of the values of the clients.
const MARKED: usize = 20;

/// Clients write while the disk of the leader fails appends and new terms fence
/// it, and go on for a while with the server that led: it answers that it doesn't
/// lead. That promises that no leader took the write, and the client makes it again
/// on the next one: no such write is ever read, or in the log of a member. Every
/// acknowledged write is read.
#[test]
fn test_write_refused_by_a_server_that_does_not_lead_is_in_no_log() {
    scenario(
        "test_write_refused_by_a_server_that_does_not_lead_is_in_no_log",
        || async move {
            let cluster = Cluster::new(3, NonZeroUsize::new(2).expect("2 is not 0"));
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let history = RefCell::new(History::new());
            cluster.start_all().await.expect("the servers start");
            let leader = Cell::new(coordinator.elect_and_add_followers().await);
            let over = Cell::new(false);

            let writes = (0..WRITERS).map(|writer| -> Pin<Box<dyn Future<Output = _>>> {
                let (client, history, leader, over) = (&client, &history, &leader, &over);
                Box::pin(async move {
                    for n in 0.. {
                        if over.get() {
                            break;
                        }
                        let key = format!("{writer}-{n}");
                        let value = marked(&key);
                        let written = client.write(leader.get(), &key, &value).await;
                        let failed = written.is_err();
                        history.borrow_mut().record(&key, &value, &written);
                        if failed {
                            oxia_rt::sleep(Duration::from_millis(5)).await;
                        }
                    }
                })
            });
            let faults = async {
                for _ in 0..ELECTIONS {
                    oxia_rt::sleep(Duration::from_millis(10 + below(20))).await;
                    let disk = cluster.disk(leader.get());
                    if chance(0.5) {
                        let appends = [DiskOp::Write, DiskOp::DataSync, DiskOp::Sync];
                        let appends = OpFilter::any().under(WAL_DIR).kinds(appends);
                        disk.fail_at(1 + below(4), libc::EIO, appends);
                        oxia_rt::sleep(Duration::from_millis(below(10))).await;
                    }
                    if chance(0.5) {
                        // It records the term too late to be elected again
                        let records = OpFilter::any().under(DATABASE_DIR);
                        disk.pause_at(1, Duration::from_secs(1), records);
                    }
                    let elected = coordinator.elect_with_retries().await;
                    for i in (0..cluster.len()).filter(|i| *i != elected) {
                        // The one that led may stay out until the next term, as with
                        // Go's coordinator: the new leader refuses it if its last entry
                        // is of a later term than the last one that the new leader had
                        if let Err(status) = coordinator.add_follower_with_retries(i).await {
                            let refused = ProtocolError::from_status(&status);
                            assert_eq!(refused, Some(ProtocolError::InvalidTerm), "{status}");
                        }
                    }
                    oxia_rt::sleep(Duration::from_millis(below(20))).await;
                    leader.set(elected);
                }
                over.set(true);
            };
            join(join_all(writes.collect()), faults).await;

            for i in 0..cluster.len() {
                cluster.disk(i).stop_failing();
            }
            let leader = coordinator.elect_and_add_followers().await;
            let mut failures = Vec::new();
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            let history = history.into_inner();
            failures.extend(check_history(&client, &history, leader).await);
            let refused: Vec<_> = history.refused().collect();
            if refused.is_empty() {
                failures.push("no server refused a write as it doesn't lead".to_owned());
            }
            for i in 0..cluster.len() {
                let logged = marked_values(cluster.disk(i));
                if logged.is_empty() {
                    failures.push(format!("the log of server {i} has no write"));
                }
                let refused = refused.iter().filter(|(_, value)| logged.contains(*value));
                failures.extend(
                    refused.map(|(key, _)| format!("the log of server {i} has {key}, refused")),
                );
            }
            failures
        },
    );
}

/// The value of `key`, which [`marked_values`] finds in a log.
fn marked(key: &str) -> Vec<u8> {
    let mut value = [MARK, key.as_bytes()].concat();
    value.resize(MARKED, b' ');
    value
}

/// The values of the clients that the files of the log on `disk` hold, whether
/// their entries are still in it or not.
fn marked_values(disk: Disk) -> BTreeSet<Vec<u8>> {
    let image = disk.image();
    let mut values = BTreeSet::new();
    for path in image.list().iter().filter(|path| path.starts_with(WAL_DIR)) {
        // A segment is a file of its full size, zeros past the entries
        let written: Vec<_> = image
            .read(path)
            .unwrap_or_default()
            .chunks(4096)
            .filter(|chunk| *chunk != &[0; 4096][..chunk.len()])
            .flatten()
            .copied()
            .collect();
        let found = written.windows(MARKED).filter(|w| w.starts_with(MARK));
        values.extend(found.map(<[u8]>::to_vec));
    }
    values
}

const SNAPSHOTS: &str = "oxia_server_snapshots_completed_count_total";

const SNAPSHOTS_STARTED: &str = "oxia_server_snapshots_started_count_total";

const APPEND_ERRORS: &str = "fanwal_append_errors_total";
