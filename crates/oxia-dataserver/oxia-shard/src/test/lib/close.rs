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

use std::path::Path;
use std::time::Duration;

use oxia_db::tests::{CapturedLogs, put, puts};

use crate::director::tests::{Env, NAMESPACE, follow_with_entry, lead, new_director, simulate};
use crate::error::ShardError;
use crate::{Role, ShardControl, ShardDirector, ShardReplication};

#[compio::test]
async fn test_shards_director_get_or_create_follower_after_close() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close().await;

        let err = sd.new_term(Some(1), None).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = sd.truncate(1, 0).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
}

/// A shard that fails to close is closed all the same.
#[compio::test]
async fn test_shards_director_close_when_the_database_fails_to_close() {
    for leading in [true, false] {
        let logs = CapturedLogs::new(tracing::Level::ERROR);
        for n in 1..=40 {
            simulate(async |env| {
                let sd = if leading {
                    let sd = lead(&env, 1, 1, None).await;
                    sd.write_and_wait(puts(vec![put("k", "v")])).await.unwrap();
                    sd
                } else {
                    let sd = env.shard(1);
                    sd.new_term(Some(1), None).await.unwrap();
                    sd
                };
                let fs = env.fs.clone();
                fs.fail_at(n);
                sd.close().await;
                fs.stop_failing();
                let err = sd.get_status().await.unwrap_err();
                assert!(matches!(err, ShardError::Closed), "{err}");
            })
            .await;
        }
        let failures = logs.lines("Closed the shard with error");
        assert!(!failures.is_empty() || !leading, "no close failed");
    }
}

/// A shard with an entry in its log that fails to close is logged, and is
/// closed all the same.
#[compio::test]
async fn test_shards_director_close_logs_the_shard_that_fails_to_close() {
    let logs = CapturedLogs::new(tracing::Level::ERROR);
    simulate(async |env| {
        let sd = env.shard(1);
        follow_with_entry(&sd).await;
        sd.close_log().await;

        sd.close().await;
        // It says so once
        sd.close().await;
        let err = sd.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
    let logged = logs.lines("Closed the shard with error");
    assert_eq!(logged.len(), 1, "{logged:?}");
}

/// A director that is dropped without a close, as when its server fails to start, ends its shards: they
/// refuse their calls at once, count no more as leaders, and close their files. A handle that is dropped
/// ends nothing, and one that is still held keeps nothing open.
#[compio::test]
async fn a_shard_closes_as_its_director_is_dropped() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let leaders = sd.inner.leaders.clone();
        let db = sd.db().await.unwrap().downgrade();
        drop(sd);
        let Env {
            fs,
            wal_dir,
            director,
        } = env;
        let sd = director.get(1, Some(Role::Leader)).unwrap();
        let written = sd.write_and_wait(puts(vec![put("k", "v")]));
        written.await.unwrap();
        assert_eq!(leaders.get(), 1);

        drop(director);
        assert_eq!(leaders.get(), 0);
        let err = sd.reading().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        while db.upgrade().is_some() {
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
        sd.close().await;

        let director = new_director(fs, Path::new(""), &wal_dir.0);
        let sd = director.get_or_create(1, NAMESPACE).unwrap();
        assert_eq!(sd.open(None).await.unwrap(), 1);
        assert_eq!(sd.value_of(b"k").await, Some(b"v".to_vec()));
        sd.close().await;
    })
    .await;
}
