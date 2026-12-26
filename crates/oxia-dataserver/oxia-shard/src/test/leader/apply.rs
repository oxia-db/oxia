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

//! The tests of the apply of the committed entries.

use crate::{Promise, Shard, ShardWriter};
use buffa::Message;
use std::pin::Pin;
use std::task::{Context, Waker};
use std::time::Duration;

use oxia_db::tests::{commit_offset, put, puts};

use super::fixtures::simulate;
use super::requests::{become_leader, capture_logs, feature_enable_values, new_term, read_value};
use crate::error::ShardError;
use crate::leader::quorum::{Proposal, append_value};
use buffa::EnumValue;
use oxia_db::INVALID_OFFSET;
use oxia_proto::proto::LogEntryValue;

/// A committed entry that keeps failing to apply holds back the next ones until
/// the end of the term, when they fail: the next leader applies them, from the
/// log. Closing the leader stops the retries too.
#[test]
fn test_leader_controller_failed_apply_until_new_term() {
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
            quorum.settled().await.unwrap();

            oxia_rt::sleep(Duration::from_secs(1)).await;
            assert!(!is_answered(&mut failure));
            assert!(!is_answered(&mut next_failure));
            assert_eq!(lc.applied_offset().await, INVALID_OFFSET);

            new_term(&lc, 2).await.unwrap();
            let err = failure.await.unwrap_err();
            assert!(matches!(err, ShardError::NotApplied { offset: 0 }), "{err}");
            let err = next_failure.await.unwrap_err();
            assert!(matches!(err, ShardError::NotApplied { offset: 1 }), "{err}");
            assert_eq!(
                err.to_string(),
                "oxia: the term ended before applying the entry 1: oxia: resource unavailable"
            );
            assert_eq!(lc.applied_offset().await, INVALID_OFFSET);
            lc.close().await.unwrap();
        });
    }
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let quorum = lc.quorum().await;
        let failure = append_value(&quorum, vec![0xff]).await;
        quorum.settled().await.unwrap();
        oxia_rt::sleep(Duration::from_secs(1)).await;
        lc.close().await.unwrap();
        let err = failure.await.unwrap_err();
        assert!(matches!(err, ShardError::NotApplied { offset: 0 }), "{err}");
    });
    simulate(async |env| {
        let lc = env.leader(1).await;
        let value = "v".repeat(1024);
        for i in 0..200 {
            lc.write_and_wait(puts(vec![put(format!("k{i:03}"), &value)]))
                .await
                .unwrap();
        }
        lc.close().await.unwrap();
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
        quorum.settled().await.unwrap();
        oxia_rt::sleep(Duration::from_millis(10)).await;
        env.fs.stop_failing();
        assert!(env.fs.ops() > ops);
        assert!(!is_answered(&mut b_failure));
        assert!(!is_answered(&mut c_failure));
        assert_eq!(lc.applied_offset().await, applied_offset);

        new_term(&lc, 3).await.unwrap();
        let err = b_failure.await.unwrap_err();
        assert!(matches!(err, ShardError::NotApplied { .. }), "{err}");
        let err = c_failure.await.unwrap_err();
        assert!(matches!(err, ShardError::NotApplied { .. }), "{err}");
        become_leader(&lc, 3, 1, &[]).await.unwrap();
        assert_eq!(read_value(&lc, "k100").await, Some(b"b".to_vec()));
        assert_eq!(read_value(&lc, "c").await, Some(b"c".to_vec()));
        assert_eq!(lc.applied_offset().await, lc.log().await.last_offset());
        assert_eq!(
            commit_offset(&lc.db().await.unwrap()).await,
            lc.log().await.last_offset()
        );
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_logs_a_failed_apply() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let lc = env.open().await;
            new_term(&lc, 1).await.unwrap();
            become_leader(&lc, 1, 1, &[]).await.unwrap();
            let quorum = lc.quorum().await;
            let failure = append_value(&quorum, LogEntryValue::default().encode_to_vec()).await;
            quorum.settled().await.unwrap();
            oxia_rt::sleep(Duration::from_secs(1)).await;
            lc.close().await.unwrap();
            failure.await.unwrap_err();
        });
    });
    let retries = logs
        .iter()
        .filter(|line| {
            line.starts_with(
                "ERROR oxia_shard::replica::applying: Failed to apply \
                 a committed entry, retrying namespace=\"default\" shard=1 term=1 offset=0 \
                 error=unknown proposal type retry_after=",
            )
        })
        .count();
    assert!(retries > 1, "{logs:#?}");
}

/// Whether the promise of a write is kept already.
fn is_answered<T>(written: &mut Promise<T>) -> bool {
    let mut cx = Context::from_waker(Waker::noop());
    Pin::new(written).poll(&mut cx).is_ready()
}
