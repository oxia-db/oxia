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
use oxia_integration::{
    Client, Cluster, Coordinator, DATABASE_DIR, History, check_history, join, join_all, scenario,
    wait_caught_up,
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
        runtime.sleep(Duration::from_millis(10)).await;
    }
}
