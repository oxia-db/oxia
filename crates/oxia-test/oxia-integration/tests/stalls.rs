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
    Client, Cluster, Coordinator, History, SHARD, StalledScan, add_followers, check_history,
    costly_scenario, counter, install_dir, scenario, wait_caught_up, wait_until,
};
use oxia_proto::replication::ServingStatus;

const CORES: NonZeroUsize = NonZeroUsize::new(2).expect("2 is not 0");

const CATCH_UP: Duration = Duration::from_secs(120);

/// How long a change of the shard takes at most, when nothing holds it up.
const PROMPT: Duration = Duration::from_secs(10);

const SNAPSHOTS: &str = "oxia_server_snapshots_completed_count_total";

/// The records of a MiB that a client scans: two fill a message of the leader, which
/// has a few messages ready while the connection takes the first.
const SCANNED: usize = 10;

/// A cluster whose leader sends a scan to a client that doesn't read it, and so stays
/// in the middle of it.
struct Stalled<'c> {
    cluster: &'c Cluster,
    coordinator: Coordinator<'c>,
    client: Client<'c>,
    history: History,
    leader: usize,
    scan: StalledScan,
}

impl<'c> Stalled<'c> {
    async fn new(cluster: &'c Cluster) -> Self {
        let coordinator = Coordinator::new(cluster);
        let client = Client::new(cluster);
        let mut history = History::new();
        cluster.start_all().await.expect("the servers start");
        let leader = coordinator.elect_and_add_followers().await;
        let value = vec![b's'; 1024 * 1024];
        for n in 0..SCANNED {
            let key = format!("scanned-{n}");
            let written = client.write(leader, &key, &value).await;
            history.record(&key, &value, &written);
        }
        let scan = client.stall_scan(leader).await;
        oxia_rt::sleep(Duration::from_secs(1)).await;
        Stalled {
            cluster,
            coordinator,
            client,
            history,
            leader,
            scan: scan.expect("the leader takes the scan"),
        }
    }

    /// Has the client read on: it gets the whole scan, or learns that it ended
    /// before. Then elects a leader, which has every acknowledged write.
    async fn read_on(self) -> Vec<String> {
        let mut failures = Vec::new();
        match oxia_rt::timeout(PROMPT, self.scan.read_on()).await {
            Ok(Ok(records)) if records.len() == SCANNED => {}
            Ok(Err(_)) => {}
            Ok(Ok(records)) => {
                failures.push(format!("the scan ends with {} records", records.len()));
            }
            Err(_) => failures.push(format!("the scan doesn't end within {PROMPT:?}")),
        }
        let leader = self.coordinator.elect_and_add_followers().await;
        let caught_up = wait_caught_up(self.cluster, &self.coordinator, CATCH_UP).await;
        failures.extend(caught_up.err().into_iter().flatten());
        failures.extend(check_history(&self.client, &self.history, leader).await);
        failures
    }
}

/// The server whose scan is stalled follows another leader.
#[test]
fn test_stalled_scan_does_not_hold_up_a_new_term() {
    scenario(
        "test_stalled_scan_does_not_hold_up_a_new_term",
        |_| async move {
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
fn test_stalled_scan_does_not_hold_up_a_deletion() {
    scenario(
        "test_stalled_scan_does_not_hold_up_a_deletion",
        |_| async move {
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
fn test_stalled_scan_does_not_hold_up_the_shutdown() {
    scenario(
        "test_stalled_scan_does_not_hold_up_the_shutdown",
        |_| async move {
            let cluster = Cluster::new(3, CORES);
            let stalled = Stalled::new(&cluster).await;
            // The database gives the scan 5 s, then its port as long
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

/// The server whose scan is stalled follows another leader, which trims the entries
/// that it misses, and sends it a snapshot.
#[test]
fn test_stalled_scan_does_not_hold_up_an_install() {
    costly_scenario(
        "test_stalled_scan_does_not_hold_up_an_install",
        |_| async move {
            let cluster = Cluster::new(3, CORES);
            let mut stalled = Stalled::new(&cluster).await;
            let (coordinator, follower) = (&stalled.coordinator, stalled.leader);
            let leader = match coordinator.transfer((follower + 1) % cluster.len()).await {
                Ok(leader) if leader != follower => leader,
                elected => return vec![format!("the election gives {elected:?}")],
            };
            if let Err(others) = add_followers(&cluster, coordinator, CATCH_UP).await {
                return others;
            }
            // From the others, not from the client of the scan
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
        |_| async move {
            let cluster = Cluster::new(3, CORES);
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
