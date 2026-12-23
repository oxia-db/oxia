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

use super::fixtures::{NAMESPACE, follow_with_entry, lead, simulate, simulate_once};
use crate::controller::shards_director::director_error::DirectorError;

#[test]
fn test_shards_director_get_or_create_follower_after_close() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close_controller().await;

        let err = sd
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
        let err = sd.get_or_create_leader(NAMESPACE, None).await.unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_checkpoint_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close_controller().await;

        let err = sd.checkpoint().await.unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_commit_offset_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close_controller().await;

        let err = sd.commit_offset().unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_with_database_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close_controller().await;

        let err = sd
            .with_database(0, async |_: &Path| {
                panic!("the database of a closed director was used")
            })
            .await
            .unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
    });
}

/// A controller that fails to close leaves the shard closed all the same.
#[test]
fn test_shards_director_close_when_the_controller_fails_to_close() {
    for leading in [true, false] {
        for n in 1..=40 {
            simulate_once(async |env| {
                let sd = if leading {
                    let sd = lead(&env, 1, 1, None).await;
                    let leader = sd.leader().unwrap();
                    leader.write(puts(vec![put("k", "v")])).await.unwrap();
                    sd
                } else {
                    let sd = env.shard(1);
                    let follower = sd.get_or_create_follower(NAMESPACE, 1, None).await.unwrap();
                    follower.new_term(1, None).await.unwrap();
                    sd
                };
                let fs = env.fs.clone();
                fs.fail_at(n);
                sd.close_controller().await;
                fs.stop_failing();
                assert!(sd.leader().is_err());
            });
        }
    }
}

/// A follower with an entry in its log that fails to close is logged, and
/// leaves the shard closed all the same.
#[test]
fn test_shards_director_close_logs_the_follower_that_fails_to_close() {
    let mut failed = false;
    for n in 1..=20 {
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
                let follower = follow_with_entry(&sd).await;
                drop(follower);

                let fs = env.fs.clone();
                fs.fail_at(n);
                sd.close_controller().await;
                fs.stop_failing();
                assert!(sd.follower().is_err());
            });
        });
        failed = captured
            .text()
            .contains("Failed to close the follower controller");
        if failed {
            break;
        }
    }
    assert!(failed);
}
