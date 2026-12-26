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

//! The tests of a shard's close, and of the calls to a closed shard.

use oxia_db::tests::CapturedLogs;

use crate::Shard;
use crate::director::tests::{NAMESPACE, simulate, simulate_once};
use crate::error::ShardError;

#[test]
fn test_shards_director_commit_offset_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close().await.unwrap();

        let err = sd.commit_offset().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    });
}

/// A shard that fails to close is logged, and is closed all the same.
#[test]
fn test_shards_director_close_logs_the_shard_that_fails_to_close() {
    let logs = CapturedLogs::new(tracing::Level::ERROR);
    simulate_once(async |env| {
        let sd = env.shard(1);
        sd.open(NAMESPACE, None).await.unwrap();
        sd.close_log().await;

        sd.close().await.unwrap_err();
        let err = sd.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    });
    let logged = logs.lines("Closed the shard with error");
    assert_eq!(logged.len(), 1, "{logged:?}");
}
