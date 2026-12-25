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

use oxia_db::tests::{Logs, put, puts};

use crate::controller::shard_director::tests::{
    NAMESPACE, follow_with_entry, lead, simulate, simulate_once,
};
use crate::error::ShardError;

#[test]
fn test_shards_director_get_or_create_follower_after_close() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close().await.unwrap();

        let err = sd.new_term(NAMESPACE, 1, None).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = sd.truncate(NAMESPACE, 1, 0).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_checkpoint_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close().await.unwrap();

        let err = sd.checkpoint().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_commit_offset_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close().await.unwrap();

        let err = sd.commit_offset().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_with_database_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close().await.unwrap();

        let err = sd
            .with_database(0, async |_: &Path| {
                panic!("the database of a closed shard was used")
            })
            .await
            .unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    });
}

/// A shard that fails to close is closed all the same.
#[test]
fn test_shards_director_close_when_the_database_fails_to_close() {
    for leading in [true, false] {
        let mut failures = 0;
        for n in 1..=40 {
            simulate_once(async |env| {
                let sd = if leading {
                    let sd = lead(&env, 1, 1, None).await;
                    sd.write(puts(vec![put("k", "v")])).await.unwrap();
                    sd
                } else {
                    let sd = env.shard(1);
                    sd.new_term(NAMESPACE, 1, None).await.unwrap();
                    sd
                };
                let fs = env.fs.clone();
                fs.fail_at(n);
                let closed = sd.close().await;
                fs.stop_failing();
                failures += usize::from(closed.is_err());
                let err = sd.get_status().await.unwrap_err();
                assert!(matches!(err, ShardError::Closed), "{err}");
            });
        }
        assert!(failures > 0 || !leading, "no close failed");
    }
}

/// A shard with an entry in its log that fails to close is logged, and is
/// closed all the same.
#[test]
fn test_shards_director_close_logs_the_shard_that_fails_to_close() {
    let captured = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_writer({
            let captured = captured.clone();
            move || captured.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        simulate_once(async |env| {
            let sd = env.shard(1);
            follow_with_entry(&sd).await;
            sd.close_log().await;

            sd.close().await.unwrap_err();
            let err = sd.get_status().await.unwrap_err();
            assert!(matches!(err, ShardError::Closed), "{err}");
        });
    });
    let logs = captured.text();
    assert!(logs.contains("Closed the shard with error"), "{logs}");
}
