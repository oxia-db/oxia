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

//! Scenarios of a shard that changes while a client stops reading, or while a disk
//! holds back the install of a snapshot (docs/rust/5-testing.md §5): neither holds
//! up the calls that come meanwhile.

#![cfg(compio_sim)]

use std::num::NonZeroUsize;
use std::time::Duration;

use compio_sim::fs::{DiskOp, OpFilter};
use compio_sim::net::{self, Group};
use oxia_integration::{
    Client, Cluster, Coordinator, DATABASE_DIR, History, SHARD, StalledRead, add_followers,
    check_history, costly_scenario, counter, install_dir, scenario, wait_caught_up, wait_until,
};
use oxia_proto::replication::ServingStatus;

const CORES: NonZeroUsize = NonZeroUsize::new(2).expect("2 is not 0");

const CATCH_UP: Duration = Duration::from_secs(120);

/// How long a change of the shard takes at most, when nothing holds it up.
const PROMPT: Duration = Duration::from_secs(10);

const SNAPSHOTS: &str = "oxia_server_snapshots_completed_count_total";

/// How long the database of a shard waits for the reads of the clients, and for the disk.
const CLOSES: Duration = Duration::from_secs(15);

/// The records of a MiB that a client reads: two fill a message of the leader.
const SCANNED: usize = 10;

/// The bytes of the key of each: nine fill a message of a list.
const KEY_LEN: usize = 256 * 1024;

/// The keys of the records that the clients read.
fn scanned() -> Vec<String> {
    let rest = "k".repeat(KEY_LEN);
    (0..SCANNED)
        .map(|n| format!("scanned-{n}-{rest}"))
        .collect()
}

/// A MiB that doesn't compress, so that the leader reads each record from the disk by itself.
fn incompressible() -> Vec<u8> {
    let mut state = 1_u64;
    let mut next = || {
        // Xorshift
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state.to_le_bytes()
    };
    (0..1024 * 1024 / 8).flat_map(|_| next()).collect()
}

/// A cluster whose leader sends reads of each kind to clients that don't take them, and so stays in
/// the middle of them.
struct Stalled<'c> {
    cluster: &'c Cluster,
    coordinator: Coordinator<'c>,
    client: Client<'c>,
    history: History,
    leader: usize,
    reads: Vec<StalledRead>,
}

impl<'c> Stalled<'c> {
    async fn new(cluster: &'c Cluster) -> Self {
        let coordinator = Coordinator::new(cluster).notifications();
        let client = Client::new(cluster);
        let mut history = History::new();
        cluster.start_all().await.expect("the servers start");
        let leader = coordinator.elect_and_add_followers().await;
        let value = incompressible();
        let keys = scanned();
        for key in &keys {
            let written = client.write(leader, key, &value).await;
            history.record(key, &value, &written);
        }
        let reads = client.stall_reads(leader, &keys).await;
        oxia_rt::sleep(Duration::from_secs(1)).await;
        Stalled {
            cluster,
            coordinator,
            client,
            history,
            leader,
            reads: reads.expect("the leader takes the reads"),
        }
    }

    /// The same, once the servers started again, with empty caches: the leader reads each result from
    /// the disk.
    async fn cold(cluster: &'c Cluster) -> Self {
        let mut stalled = Stalled::new(cluster).await;
        stalled.reads.clear();
        let started = cluster.restart_all().await;
        started.expect("the servers start again");
        stalled.leader = stalled.coordinator.elect_and_add_followers().await;
        stalled
    }

    /// Has the clients read, and stop.
    async fn stall(&mut self) {
        let reads = self.client.stall_reads(self.leader, &scanned()).await;
        self.reads = reads.expect("the leader takes the reads");
    }

    /// Has the leader delete the shard, or close with its server, and returns whether it does so in
    /// time.
    async fn close(&self, is_deleted: bool) -> Vec<String> {
        let closing = async {
            if is_deleted {
                let deleted = self.coordinator.delete(self.leader).await;
                deleted.expect("the leader deletes the shard");
            } else {
                self.cluster.close(self.leader).await;
            }
        };
        match oxia_rt::timeout(CLOSES, closing).await {
            Ok(()) => Vec::new(),
            Err(_) => vec![format!("deleted: {is_deleted}: no close within {CLOSES:?}")],
        }
    }

    /// Has the clients read on: each gets the whole read, or learns that it ended
    /// before. Then elects a leader, which has every acknowledged write.
    async fn read_on(self) -> Vec<String> {
        let mut failures = read_all(self.reads).await;
        let leader = self.coordinator.elect_and_add_followers().await;
        let caught_up = wait_caught_up(self.cluster, &self.coordinator, CATCH_UP).await;
        failures.extend(caught_up.err().into_iter().flatten());
        failures.extend(check_history(&self.client, &self.history, leader).await);
        failures
    }
}

/// Takes each of `reads` to its end: all of its results, unless its call fails.
async fn read_all(reads: Vec<StalledRead>) -> Vec<String> {
    let mut failures = Vec::new();
    for read in reads {
        let method = read.method;
        match oxia_rt::timeout(PROMPT, read.read_on()).await {
            Ok(Ok(results)) if results == SCANNED => {}
            Ok(Err(_)) => {}
            Ok(Ok(results)) => failures.push(format!("{method} ends with {results} results")),
            Err(_) => failures.push(format!("{method} doesn't end within {PROMPT:?}")),
        }
    }
    failures
}

/// The server whose reads are stalled follows another leader.
#[test]
fn test_stalled_reads_do_not_hold_up_a_new_term() {
    scenario(
        "test_stalled_reads_do_not_hold_up_a_new_term",
        || async move {
            let cluster = Cluster::new(3, CORES);
            let stalled = Stalled::new(&cluster).await;
            let elected = stalled.coordinator.transfer((stalled.leader + 1) % 3);
            match oxia_rt::timeout(PROMPT, elected).await {
                Ok(Ok(leader)) if leader != stalled.leader => stalled.read_on().await,
                elected => vec![format!("the election gives {elected:?} within {PROMPT:?}")],
            }
        },
    );
}

#[test]
fn test_stalled_reads_do_not_hold_up_a_deletion() {
    scenario(
        "test_stalled_reads_do_not_hold_up_a_deletion",
        || async move {
            let cluster = Cluster::new(3, CORES);
            let stalled = Stalled::new(&cluster).await;
            let deleted = stalled.coordinator.delete(stalled.leader);
            match oxia_rt::timeout(PROMPT, deleted).await {
                Ok(Ok(())) => stalled.read_on().await,
                deleted => vec![format!("the deletion gives {deleted:?} within {PROMPT:?}")],
            }
        },
    );
}

#[test]
fn test_stalled_reads_do_not_hold_up_the_shutdown() {
    scenario(
        "test_stalled_reads_do_not_hold_up_the_shutdown",
        || async move {
            let cluster = Cluster::new(3, CORES);
            let stalled = Stalled::new(&cluster).await;
            // The database gives the reads 5 s, then its port as long
            let within = PROMPT * 3 / 2;
            let closed = cluster.close(stalled.leader);
            if oxia_rt::timeout(within, closed).await.is_err() {
                return vec![format!("the server doesn't close within {within:?}")];
            }
            let started = cluster.start(stalled.leader).await;
            started.expect("the server starts again");
            stalled.read_on().await
        },
    );
}

/// The server whose reads are stalled follows another leader, which trims the entries
/// that it misses, and sends it a snapshot.
#[test]
fn test_stalled_reads_do_not_hold_up_an_install() {
    costly_scenario(
        "test_stalled_reads_do_not_hold_up_an_install",
        || async move {
            let cluster = Cluster::with_short_retention(3, CORES);
            let mut stalled = Stalled::new(&cluster).await;
            let (coordinator, follower) = (&stalled.coordinator, stalled.leader);
            let leader = match coordinator.transfer((follower + 1) % cluster.len()).await {
                Ok(leader) if leader != follower => leader,
                elected => return vec![format!("the election gives {elected:?}")],
            };
            if let Err(others) = add_followers(&cluster, coordinator, CATCH_UP).await {
                return others;
            }
            // From the others, not from the clients of the reads
            for i in (0..cluster.len()).filter(|i| *i != follower) {
                net::partition(cluster.machine(follower), cluster.machine(i));
            }
            let (client, history) = (&stalled.client, &mut stalled.history);
            client.outgrow_segment(leader, history).await;
            let snapshots = counter(SNAPSHOTS);
            net::heal_all();
            let caught_up = wait_caught_up(&cluster, coordinator, CATCH_UP).await;
            if let Err(behind) = caught_up {
                return behind;
            }
            if counter(SNAPSHOTS) == snapshots {
                return vec!["the follower caught up without a snapshot".to_owned()];
            }
            stalled.read_on().await
        },
    );
}

/// How long the disk holds the reads of a database, longer than the database waits for the reads of
/// the clients as it closes.
const HELD_READ: Duration = Duration::from_secs(8);

/// How many of them it holds: one of each read.
const HELD_READS: u64 = 4;

/// The database of a shard closes, for the deletion of the shard or with its server, while the disk
/// holds the reads of the clients: they end as the disk answers, and the close with them.
#[test]
fn test_reads_that_wait_for_the_disk_do_not_hold_up_the_close() {
    scenario(
        "test_reads_that_wait_for_the_disk_do_not_hold_up_the_close",
        || async move {
            let mut failures = Vec::new();
            for is_deleted in [true, false] {
                let cluster = Cluster::new(3, CORES);
                let mut stalled = Stalled::cold(&cluster).await;
                let disk = cluster.disk(stalled.leader);
                let held = OpFilter::any().under(DATABASE_DIR).kinds([DiskOp::Read]);
                // The first of each read: one alone would hold the close twice as long with two
                for n in 1..=HELD_READS {
                    disk.pause_at(n, HELD_READ, held.clone());
                }
                let before = disk.ops(&held);
                stalled.stall().await;
                let waits = async || disk.ops(&held) >= before + HELD_READS;
                let at_once = Duration::from_secs(1);
                if let Err(failure) = wait_until(at_once, "the reads of the disk", waits).await {
                    return vec![failure];
                }
                failures.extend(stalled.close(is_deleted).await);
                failures.extend(read_all(stalled.reads).await);
            }
            failures
        },
    );
}

/// The same for clients that stop, whose reads would have waited for the disk again: nothing would
/// go on with them as it answers.
#[test]
fn test_stalled_reads_of_the_disk_do_not_hold_up_the_close() {
    scenario(
        "test_stalled_reads_of_the_disk_do_not_hold_up_the_close",
        || async move {
            let mut failures = Vec::new();
            for is_deleted in [true, false] {
                let cluster = Cluster::new(3, CORES);
                let mut stalled = Stalled::cold(&cluster).await;
                stalled.stall().await;
                oxia_rt::sleep(Duration::from_secs(1)).await;
                failures.extend(stalled.close(is_deleted).await);
                failures.extend(read_all(stalled.reads).await);
            }
            failures
        },
    );
}

/// How long the disk of a follower holds a write of the snapshot that it installs.
const HELD_INSTALL: Duration = Duration::from_secs(20);

/// How long Go's coordinator waits, as it starts, for the status of each member of
/// a shard: it elects a new leader if one doesn't answer, or isn't in its role.
const VERIFIES: Duration = Duration::from_secs(3);

/// A follower installs a snapshot, as its leader trimmed the entries that it
/// misses, when another coordinator takes over: the follower tells it at once that
/// it follows the leader of the term, as before the install.
#[test]
fn test_follower_tells_its_status_while_it_installs_a_snapshot() {
    costly_scenario(
        "test_follower_tells_its_status_while_it_installs_a_snapshot",
        || async move {
            let cluster = Cluster::with_short_retention(3, CORES);
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            cluster.start_all().await.expect("the servers start");
            let leader = coordinator.elect_and_add_followers().await;
            let follower = (leader + 1) % cluster.len();
            let written = client.write(leader, "first", b"f").await;
            history.record("first", b"f", &written);
            if let Err(behind) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                return behind;
            }
            let others = (0..cluster.len()).filter(|i| *i != follower);
            let others = others.fold(Group::outside(), |g, i| g.and(cluster.machine(i)));
            net::partition(cluster.machine(follower), others);
            client.outgrow_segment(leader, &mut history).await;

            let disk = cluster.disk(follower);
            let installs = OpFilter::any().under(install_dir(SHARD));
            let installs = installs.kinds([DiskOp::Write]);
            disk.pause_at(1, HELD_INSTALL, installs.clone());
            net::heal_all();
            let installing = async || disk.ops(&installs) > 0;
            if let Err(failure) = wait_until(CATCH_UP, "the install", installing).await {
                return vec![failure];
            }
            let mut failures = Vec::new();
            let successor = coordinator.successor();
            for i in 0..cluster.len() {
                let role = if i == leader {
                    ServingStatus::LEADER
                } else {
                    ServingStatus::FOLLOWER
                };
                let status = oxia_rt::timeout(VERIFIES, successor.status(i)).await;
                let status = status.map(|status| status.map(|s| (s.term, s.status.as_known())));
                if !matches!(status, Ok(Ok(told)) if told == (successor.term(), Some(role))) {
                    failures.push(format!("server {i} tells {status:?} within {VERIFIES:?}"));
                }
            }

            if let Err(behind) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(behind);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}
