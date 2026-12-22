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

//! Scenarios of the disk faults of the WAL (docs/rust/5-testing.md §5).

#![cfg(compio_sim)]

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::time::Duration;

use compio_sim::fs::{DiskOp, OpFilter};
use oxia_dataserver::option::Options;
use oxia_integration::{
    Client, Cluster, Coordinator, DATABASE_DIR, History, WAL_DIR, check_history, costly_scenario,
    counter, join, join_all, scenario, wait_caught_up,
};
use oxia_rt::Runtime;

const CATCH_UP: Duration = Duration::from_secs(120);

const WAL_WRITE_ERRORS: &str = "oxia_server_wal_write_errors_count_total";

const KV_READ_ERRORS: &str = "oxia_server_kv_read_errors_count_total";

const WAL_READ_ERRORS: &str = "oxia_server_wal_read_errors_count_total";

const RETENTION: Duration = Duration::from_secs(60);

const MIB: usize = 1024 * 1024;

const PADS: usize = 5;

#[test]
fn test_leader_retries_the_apply_whose_wal_read_fails_past_retention() {
    costly_scenario(
        "test_leader_retries_the_apply_whose_wal_read_fails_past_retention",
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
            let (kv_errors, wal_errors) = (counter(KV_READ_ERRORS), counter(WAL_READ_ERRORS));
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
                wait_for(&runtime, || counter(WAL_READ_ERRORS) > wal_errors).await;
                runtime.sleep(RETENTION * 12).await;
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
            let wal_errors = counter(WAL_READ_ERRORS) - wal_errors;
            if wal_errors != 1 {
                failures.push(format!("{wal_errors} reads of the WAL failed, not 1"));
            }
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}

#[test]
fn test_leader_whose_wal_write_fails_recovers_at_its_next_term() {
    scenario(
        "test_leader_whose_wal_write_fails_recovers_at_its_next_term",
        |_| async move {
            let cores = NonZeroUsize::new(2).expect("2 is not 0");
            let cluster = Cluster::new(3, cores);
            let coordinator = Coordinator::new(&cluster);
            let client = Client::new(&cluster);
            let mut history = History::new();
            for i in 0..cluster.len() {
                cluster.start(i).await.expect("a server starts");
            }
            let leader = coordinator.elect_and_add_followers().await;
            let written = client.write(leader, "a", b"1").await;
            history.record("a", b"1", &written);

            let write_errors = counter(WAL_WRITE_ERRORS);
            let wal_writes = OpFilter::any().under(WAL_DIR).kinds([DiskOp::Write]);
            cluster.disk(leader).fail_at(1, libc::EIO, wal_writes);
            let written = client.write(leader, "b", b"2").await;
            history.record("b", b"2", &written);
            let written = client.write(leader, "c", b"3").await;
            history.record("c", b"3", &written);
            cluster.disk(leader).stop_failing();

            let mut failures = Vec::new();
            if counter(WAL_WRITE_ERRORS) == write_errors {
                failures.push("no write of the WAL failed".to_owned());
            }
            let leader = coordinator.elect_and_add_followers().await;
            let written = client.write(leader, "d", b"4").await;
            if written.is_err() {
                failures.push(format!("the write after the new term failed: {written:?}"));
            }
            history.record("d", b"4", &written);
            if let Err(caught_up) = wait_caught_up(&cluster, &coordinator, CATCH_UP).await {
                failures.extend(caught_up);
            }
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}

fn short_retention(options: &mut Options) {
    options.storage.wal.retention = oxia_config::Duration::from_secs(60);
    small_cache(options);
}

fn small_cache(options: &mut Options) {
    options.storage.wal.cache_size_mb = 1;
}

async fn wait_for(runtime: &Runtime, done: impl Fn() -> bool) {
    while !done() {
        runtime.sleep(Duration::from_millis(100)).await;
    }
}
