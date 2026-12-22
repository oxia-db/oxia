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

//! Scenarios of the disk faults of the databases (docs/rust/5-testing.md §5).

#![cfg(compio_sim)]

use std::num::NonZeroUsize;
use std::time::Duration;

use compio_sim::fs::{DiskOp, OpFilter};
use oxia_integration::{
    Client, Cluster, Coordinator, DATABASE_DIR, History, check_history, counter, scenario,
    wait_caught_up,
};

const CATCH_UP: Duration = Duration::from_secs(120);

const READ_ERRORS: &str = "oxia_server_kv_read_errors_count_total";

#[test]
fn test_leader_retries_the_apply_whose_cold_read_fails() {
    scenario(
        "test_leader_retries_the_apply_whose_cold_read_fails",
        |_| async move {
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
            let (reads_before, errors_before) = (disk.ops(&reads), counter(READ_ERRORS));
            disk.fail_at(1, libc::EIO, reads.clone());
            let written = client.write(leader, "k", b"v1").await;
            history.record("k", b"v1", &written);

            let mut failures = Vec::new();
            if let Err(status) = &written {
                failures.push(format!("the put failed: {status}"));
            }
            let errors = counter(READ_ERRORS) - errors_before;
            if errors != 1 {
                failures.push(format!(
                    "{errors} reads of the leader's apply failed, not 1"
                ));
            }
            let reads = disk.ops(&reads) - reads_before;
            if reads < 2 {
                failures.push(format!(
                    "the leader read its database {reads} times, not again after the failure"
                ));
            }
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}
