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

use oxia_db::tests::CapturedLogs;

use super::*;
use crate::storage::log::tests::NAMESPACE;

/// The hooks only log what happens to the log: fanwal recovers from a failed
/// write by itself, and a log that stopped for good fails every call.
#[compio::test]
async fn test_shard_hooks_log_what_happens_to_the_log() {
    let logs = CapturedLogs::new(tracing::Level::INFO);
    let hooks = ShardHooks {
        namespace: NAMESPACE.to_owned(),
        shard: 0,
        before_trim: async || Err(io::Error::other("a failure")),
    };
    let failed = hooks.before_trim(0).await.unwrap_err();
    assert_eq!(failed.to_string(), "a failure");
    hooks.on_disk_full().await;
    let cause = Arc::new(io::Error::other("the disk failed"));
    hooks.on_write_error(Arc::clone(&cause)).await;
    hooks.on_failed(cause).await;
    for expected in [
        "Failed to flush the database before trimming the wal",
        "The disk has no room for the next segment of the wal",
        "A write of the wal failed: it fails the writes until the disk recovers",
        "The wal stopped for good: the shard fails its writes until the server restarts",
    ] {
        assert_eq!(logs.lines(expected).len(), 1, "{expected}");
    }
}
