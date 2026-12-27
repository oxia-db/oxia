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
use std::time::Duration;

use oxia_db::tests::{CapturedLogs, poll_now};
use oxia_stream::LocalClient;

use crate::director::tests::{fenced, simulate};
use crate::error::ShardError;
use crate::{ShardControl, ShardReplication};

/// A close goes on to its end though its caller goes away: the next one waits for it, and finds the files
/// closed.
#[compio::test]
async fn a_close_goes_on_without_its_caller() {
    simulate(async |env| {
        let sd = fenced(&env, 1, 1, None).await;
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

/// A shard that fails to close is closed all the same, and one whose new term isn't stored stays in its own.
#[compio::test]
async fn a_shard_goes_on_after_its_database_failed() {
    let logs = CapturedLogs::new(tracing::Level::ERROR);
    simulate(async |env| {
        let sd = fenced(&env, 1, 1, None).await;
        env.fs.fail_at(1);
        let err = sd.new_term(Some(2), None).await.unwrap_err();
        let failed = err.to_string();
        assert!(failed.starts_with("persistent term failed: "), "{failed}");
        env.fs.stop_failing();
        assert_eq!(sd.term().await, 1);

        sd.close_log().await;
        sd.close().await;
        let err = sd.new_term(Some(2), None).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
    assert_eq!(logs.lines("Closed the shard with error").len(), 1);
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
