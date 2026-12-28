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

use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use oxia_db::tests::{CapturedLogs, poll_now, put, puts};
use oxia_stream::LocalClient;

use crate::director::tests::{follow_with_entry, lead, simulate};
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

/// A close goes on to its end though its caller goes away: the next one waits for it, and finds the files
/// closed.
#[compio::test]
async fn a_close_goes_on_without_its_caller() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let reading = sd.db().await.unwrap();
        let weak = reading.downgrade();
        {
            let mut closing = pin!(sd.close());
            let closed = oxia_rt::timeout(Duration::from_millis(50), closing.as_mut()).await;
            closed.expect_err("it doesn't wait for the reader");
        }
        let mut again = pin!(sd.close());
        let closed = oxia_rt::timeout(Duration::from_millis(50), again.as_mut()).await;
        closed.expect_err("it doesn't wait for the first one");
        drop(reading);
        again.await;
        assert!(weak.upgrade().is_none());

        let sd = env.shard(1);
        assert_eq!(sd.open(None).await.unwrap(), 1);
        sd.close().await;
    })
    .await;
}

/// The files close though the caller of the close goes away while a change still runs, and nobody closes
/// the shard again.
#[compio::test]
async fn a_close_goes_on_without_its_caller_behind_a_change() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.new_term(Some(1), None).await.unwrap();
        let weak = sd.db().await.unwrap().downgrade();
        let (_leader, requests, replies) = LocalClient::open(1);
        let mut installing = pin!(sd.install_snapshot(1, None, requests, replies));
        assert!(poll_now(installing.as_mut()).is_pending());
        // It waits for its first chunk
        oxia_rt::sleep(Duration::from_millis(10)).await;
        assert!(poll_now(pin!(sd.close())).is_pending());
        installing.await.unwrap_err();
        let closed = async {
            while weak.upgrade().is_some() {
                oxia_rt::sleep(Duration::from_millis(1)).await;
            }
        };
        let closed = oxia_rt::timeout(Duration::from_secs(10), closed).await;
        closed.expect("nobody closes the files");
    })
    .await;
}

/// A director that is dropped without a close, as when its server panics, ends its shards: they refuse
/// their calls at once, and count no more as leaders. A handle that is dropped ends nothing. Nobody closes
/// their files: the process ends then.
#[compio::test]
async fn a_shard_refuses_its_calls_as_its_director_is_dropped() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let role_counts = Rc::clone(&sd.inner.role_counts);
        drop(sd);
        let sd = env.director.get(1, Some(Role::Leader)).unwrap();
        let written = sd.write_and_wait(puts(vec![put("k", "v")]));
        written.await.unwrap();
        assert_eq!(role_counts.leaders(), 1);

        drop(env);
        assert_eq!(role_counts.leaders(), 0);
        for err in [
            sd.reading().await.unwrap_err(),
            sd.new_term(Some(2), None).await.unwrap_err(),
            sd.get_status().await.unwrap_err(),
        ] {
            assert!(matches!(err, ShardError::Closed), "{err}");
        }
        sd.close().await;
    })
    .await;
}
