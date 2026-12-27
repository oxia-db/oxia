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

//! The tests of what a shard does when things happen to its log.

use oxia_db::Database;
use oxia_db::tests::{CapturedLogs, follow, put, puts, write_entry};
use roble::sim::SimFs;

use super::*;
use crate::storage::log::tests::{NAMESPACE, open_db, run};

/// The hooks only log what happens to the log: fanwal recovers from a failed
/// write by itself, and a log that stopped for good fails every call.
#[compio::test]
async fn test_shard_hooks_log_what_happens_to_the_log() {
    let logs = CapturedLogs::new(tracing::Level::INFO);
    run("hooks", async |_| {
        let fs = SimFs::new();
        let mut db = open_db(&fs).await;
        let entry = write_entry(0, puts(vec![put("k", "v")]));
        follow(&mut db, &entry).await.unwrap();
        fs.fail_at(1);
        let hooks = ShardHooks::new(NAMESPACE, 0, db.reader().downgrade());
        let flushed = hooks.before_trim(0).await.unwrap_err();
        assert!(flushed.to_string().contains("simulated failure"));
        hooks.on_disk_full().await;
        let cause = Arc::new(io::Error::other("the disk failed"));
        hooks.on_write_error(Arc::clone(&cause)).await;
        hooks.on_failed(cause).await;
    })
    .await;
    for expected in [
        "Failed to flush the database before trimming the wal",
        "The disk has no room for the next segment of the wal",
        "A write of the wal failed: it fails the writes until the disk recovers",
        "The wal stopped for good: the shard fails its writes until the server restarts",
    ] {
        assert_eq!(logs.lines(expected).len(), 1, "{expected}");
    }
}

/// The hooks don't keep the database open. Once it closed, it has nothing left to flush: a trim
/// goes on.
#[compio::test]
async fn test_shard_hooks_flush_nothing_once_the_database_closed() {
    run("closed", async |_| {
        let db = open_db(&SimFs::new()).await;
        let hooks = ShardHooks::new(NAMESPACE, 0, db.reader().downgrade());
        db.close().await.unwrap();
        hooks.before_trim(0).await.unwrap();
    })
    .await;
}
