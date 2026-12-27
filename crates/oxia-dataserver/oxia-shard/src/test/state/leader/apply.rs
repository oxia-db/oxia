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

//! The tests of the apply of the committed entries, and its retries.

use crate::Leadership;
use buffa::Message;
use std::time::Duration;

use super::fixtures::{Env, simulate};
use super::requests::{
    become_leader, become_leader_request, become_leader_with, capture_logs, new_term,
    new_term_with_features, write,
};
use crate::state::leader::quorum::append_value;
use oxia_db::{Database, INVALID_OFFSET, INVALID_TERM};
use oxia_proto::proto::LogEntryValue;
use oxia_proto::replication::Feature;

#[compio::test]
async fn test_leader_controller_logs_a_failed_apply() {
    let logs = capture_logs(async {
        simulate(async |env| {
            let lc = env.open().await;
            new_term(&lc, 1).await.unwrap();
            become_leader(&lc, 1, 1, &[]).await.unwrap();
            let quorum = lc.quorum().await;
            let failure = append_value(&quorum, LogEntryValue::default().encode_to_vec()).await;
            quorum.settle().await.unwrap();
            oxia_rt::sleep(Duration::from_secs(1)).await;
            lc.close().await;
            failure.await.unwrap_err();
        })
        .await;
    })
    .await;
    let retries = logs
        .iter()
        .filter(|line| {
            line.starts_with(
                "ERROR oxia_shard::state::apply_committed: Failed to apply \
                 a committed entry, retrying namespace=\"default\" shard=1 term=1 offset=0 \
                 error=unknown proposal type retry_after=",
            )
        })
        .count();
    assert!(retries > 1, "{logs:#?}");
}

#[compio::test]
async fn test_leader_controller_retries_failed_apply() {
    let checksum = [Feature::FEATURE_DB_CHECKSUM];
    retries_each_failure(async |env, n| {
        let lc = env.open().await;
        new_term_with_features(&lc, 1, &checksum).await;
        become_leader(&lc, 1, 1, &checksum).await.unwrap();
        let lc = env.reopen_cold(lc).await;
        new_term_with_features(&lc, 2, &checksum).await;
        let request = Leadership {
            features_supported: checksum.iter().map(|f| (*f).into()).collect(),
            ..become_leader_request(2, 2, &[("f1", INVALID_TERM, INVALID_OFFSET)])
        };
        become_leader_with(&lc, &request).await.unwrap();

        let ops = env.fs.ops();
        env.fs.fail_at(n);
        let written = write(&lc, "k100").await;
        env.fs.stop_failing();
        let failed = env.fs.ops() - ops >= n;
        if written.is_ok() {
            write(&lc, "k101").await.unwrap();
            let follower = env.follower_db(&lc, "f1").await;
            env.assert_same_as(&lc, &follower).await;
            new_term_with_features(&lc, 3, &checksum).await;
            become_leader(&lc, 3, 1, &checksum).await.unwrap();
            env.assert_same_as(&lc, &follower).await;
            follower.close().await.unwrap();
        }
        lc.close().await;
        (failed, written.is_ok())
    })
    .await;
}

async fn retries_each_failure(test: impl AsyncFn(&Env, u64) -> (bool, bool)) {
    let mut retried = 0;
    for n in 1.. {
        let (mut failed, mut written) = (false, false);
        let logs = capture_logs(async {
            (failed, written) = simulate(async |env| test(&env, n).await).await;
        })
        .await;
        if logs
            .iter()
            .any(|line| line.contains("Failed to apply a committed entry, retrying"))
        {
            assert!(written, "{n}: the write of a retried entry failed");
            retried += 1;
        }
        if !failed {
            break;
        }
    }
    assert!(retried > 0);
}
