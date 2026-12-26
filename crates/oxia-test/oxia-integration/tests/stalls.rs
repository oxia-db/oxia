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

//! Scenarios of a shard that changes while a disk holds back the install of a
//! snapshot (docs/rust/5-testing.md §5): it doesn't hold up the calls that come
//! meanwhile.

#![cfg(compio_sim)]

use std::num::NonZeroUsize;
use std::time::Duration;

use compio_sim::fs::{DiskOp, OpFilter};
use compio_sim::net::{self, Group};
use oxia_integration::{
    Client, Cluster, Coordinator, History, SHARD, check_history, costly_scenario, install_dir,
    wait_caught_up, wait_until,
};
use oxia_proto::replication::ServingStatus;

const CORES: NonZeroUsize = NonZeroUsize::new(2).expect("2 is not 0");

const CATCH_UP: Duration = Duration::from_secs(120);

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
