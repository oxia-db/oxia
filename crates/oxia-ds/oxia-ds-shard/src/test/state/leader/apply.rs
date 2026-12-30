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

use crate::{Leadership, Promise};
use buffa::Message;
use oxia_proto::io::oxia::proto::v1::PutRequest;
use std::pin::Pin;
use std::task::{Context, Waker};
use std::time::Duration;

use crate::state::leader::session::tests::create_session;
use oxia_ds_db::tests::{CapturedLogs, commit_offset, put, puts};

use super::fixtures::{Env, for_each_failing_op, simulate};
use super::requests::{
    become_leader, become_leader_request, become_leader_with, capture_logs, feature_enable_values,
    new_term, new_term_with_features, read_value, write,
};
use crate::error::ShardError;
use crate::state::leader::quorum::{Proposal, ProposalWriter, append_value};
use buffa::EnumValue;
use oxia_ds_db::{Database, DatabaseReader, INVALID_OFFSET, INVALID_TERM};
use oxia_proto::proto::LogEntryValue;
use oxia_proto::replication::Feature;

/// A committed entry that keeps failing to apply holds back the next ones until
/// the end of the term, when they fail: the next leader applies them, from the
/// log. Closing the leader stops the retries too.
#[compio::test]
async fn test_leader_controller_failed_apply_until_new_term() {
    for value in [
        // An unsupported feature, which the database refuses
        LogEntryValue {
            value: feature_enable_values(&[EnumValue::from(999)]).into(),
            ..LogEntryValue::default()
        }
        .encode_to_vec(),
        // No request
        LogEntryValue::default().encode_to_vec(),
        // Not a value
        vec![0xff],
    ] {
        simulate(async |env| {
            let lc = env.open().await;
            new_term(&lc, 1).await.unwrap();
            become_leader(&lc, 1, 1, &[]).await.unwrap();
            let quorum = lc.quorum().await;
            let mut failure = append_value(&quorum, value.clone()).await;
            let next = Proposal::Write(puts(vec![put("a", "0")]));
            let mut next_failure = quorum.write(next).await.unwrap();
            quorum.settle().await.unwrap();

            oxia_rt::sleep(Duration::from_secs(1)).await;
            assert!(!is_answered(&mut failure));
            assert!(!is_answered(&mut next_failure));
            assert_eq!(lc.applied_offset().await, INVALID_OFFSET);

            new_term(&lc, 2).await.unwrap();
            let err = failure.await.unwrap_err();
            assert!(
                matches!(err, ShardError::EntryNotApplied { offset: 0 }),
                "{err}"
            );
            let err = next_failure.await.unwrap_err();
            assert!(
                matches!(err, ShardError::EntryNotApplied { offset: 1 }),
                "{err}"
            );
            assert_eq!(
                err.to_string(),
                "oxia: the term ended before applying the entry 1: oxia: resource unavailable"
            );
            assert_eq!(lc.applied_offset().await, INVALID_OFFSET);
            lc.close().await;
        })
        .await;
    }
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let quorum = lc.quorum().await;
        let failure = append_value(&quorum, vec![0xff]).await;
        quorum.settle().await.unwrap();
        oxia_rt::sleep(Duration::from_secs(1)).await;
        lc.close().await;
        let err = failure.await.unwrap_err();
        assert!(
            matches!(err, ShardError::EntryNotApplied { offset: 0 }),
            "{err}"
        );
    })
    .await;
    simulate(async |env| {
        let lc = env.leader(1).await;
        let value = "v".repeat(1024);
        for i in 0..200 {
            lc.write_and_wait(puts(vec![put(format!("k{i:03}"), &value)]))
                .await
                .unwrap();
        }
        lc.close().await;
        let env = env.cold();
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        let quorum = lc.quorum().await;
        // The log is not on the simulated filesystem: its first operation from
        // now on is the apply's read of the cold key
        let (ops, applied_offset) = (env.fs.ops(), lc.applied_offset().await);
        env.fs.fail_at(1);
        let b = Proposal::Write(puts(vec![put("k100", "b")]));
        let mut b_failure = quorum.write(b).await.unwrap();
        let c = Proposal::Write(puts(vec![put("c", "c")]));
        let mut c_failure = quorum.write(c).await.unwrap();
        quorum.settle().await.unwrap();
        oxia_rt::sleep(Duration::from_millis(10)).await;
        env.fs.stop_failing();
        assert!(env.fs.ops() > ops);
        assert!(!is_answered(&mut b_failure));
        assert!(!is_answered(&mut c_failure));
        assert_eq!(lc.applied_offset().await, applied_offset);

        new_term(&lc, 3).await.unwrap();
        let err = b_failure.await.unwrap_err();
        assert!(matches!(err, ShardError::EntryNotApplied { .. }), "{err}");
        let err = c_failure.await.unwrap_err();
        assert!(matches!(err, ShardError::EntryNotApplied { .. }), "{err}");
        become_leader(&lc, 3, 1, &[]).await.unwrap();
        assert_eq!(read_value(&lc, "k100").await, Some(b"b".to_vec()));
        assert_eq!(read_value(&lc, "c").await, Some(b"c".to_vec()));
        assert_eq!(lc.applied_offset().await, lc.log().await.last_offset());
        assert_eq!(
            commit_offset(&lc.db().await.unwrap()).await,
            lc.log().await.last_offset()
        );
        lc.close().await;
    })
    .await;
}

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
                "ERROR oxia_ds_shard::state::apply_worker: Failed to apply \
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

#[compio::test]
async fn test_leader_controller_retries_failed_apply_from_wal() {
    retries_each_failure(async |env, n| {
        let lc = env.leader(1).await;
        let session = create_session(&lc, 60_000).await.unwrap();
        let lc = env.reopen_cold(lc).await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();

        let ops = env.fs.ops();
        env.fs.fail_at(n);
        let request = PutRequest {
            sequence_key_delta: vec![1],
            partition_key: Some("x".into()),
            session_id: Some(session),
            ..put("k100", "s")
        };
        let written = lc.write_and_wait(puts(vec![request])).await;
        env.fs.stop_failing();
        let failed = env.fs.ops() - ops >= n;
        if let Ok(response) = &written {
            assert_eq!(
                response.puts[0].key.as_deref(),
                Some(format!("k100-{:020}", 1).as_bytes())
            );
        }
        lc.close().await;
        (failed, written.is_ok())
    })
    .await;
}

/// Whether the promise of a write is kept already.
fn is_answered<T>(written: &mut Promise<T>) -> bool {
    let mut cx = Context::from_waker(Waker::noop());
    Pin::new(written).poll(&mut cx).is_ready()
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

/// A flush of a leader fails at each of its operations in turn, once. Its database then takes the next one, or
/// takes no change any more, if its MANIFEST failed: what applies the entries panics, which ends the process of a
/// server. Without the hook of the servers, as here, the writes fail. None is left without an answer, by a shard
/// that still leads. Not in the Go tests.
#[compio::test]
async fn test_leader_controller_answers_its_writes_after_a_failed_flush() {
    // Its shards may fail to close
    let _logs = CapturedLogs::new(tracing::Level::ERROR);
    // More than the memtables of its database hold
    let value = "v".repeat(1 << 20);
    let mut ended = 0;
    for_each_failing_op(async |n| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            write(&lc, "a").await.unwrap();
            let db = lc.db().await.unwrap();
            let (_, failed) = env.failing_at(n, async || db.flush().await).await;
            drop(db);
            for i in 0..6 {
                let written = lc.write_and_wait(puts(vec![put(format!("k{i}"), &value)]));
                let written = oxia_rt::timeout(Duration::from_secs(10), written).await;
                match written.expect("the write gets an answer") {
                    Ok(_) => {}
                    Err(ShardError::EntryNotApplied { .. }) => {
                        ended += 1;
                        break;
                    }
                    Err(error) => panic!("{error}"),
                }
            }
            lc.close().await;
            failed
        })
        .await
    })
    .await;
    assert!(ended > 0);
}
