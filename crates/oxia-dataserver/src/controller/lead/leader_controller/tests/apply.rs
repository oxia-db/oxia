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

use buffa::Message;
use oxia_proto::io::oxia::proto::v1::PutRequest;
use oxia_proto::replication::BecomeLeaderRequest;
use std::time::Duration;

use crate::controller::lead::session_manager::tests::create_session;
use crate::db::kvstore::BATCH_GET_NEW_ITER;
use crate::db::tests::{put, puts};
use crate::wal::READ_NEXT;

use super::fixtures::{Env, Failing, Lc, simulate};
use super::requests::{
    become_leader, become_leader_request, become_leader_with, capture_logs, feature_enable_values,
    new_term, new_term_with_features, read_value, write,
};
use crate::controller::lead::leader_controller::error::LeaderError;
use crate::controller::lead::leader_controller::log::write_entry_value;
use crate::db::INVALID_TERM;
use crate::wal::{self, INVALID_OFFSET};
use buffa::EnumValue;
use oxia_proto::proto::{LogEntryValue, WriteRequests};
use oxia_proto::replication::Feature;
use std::rc::Rc;
use tokio::sync::oneshot;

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
            let (failed, mut failure) = oneshot::channel();
            let (next, mut next_failure) = oneshot::channel();
            lc.propose(|_| value.clone(), Some(failed)).await.unwrap();
            let request = LogEntryValue {
                value: WriteRequests {
                    writes: vec![puts(vec![put("a", "0")])],
                    ..WriteRequests::default()
                }
                .into(),
                ..LogEntryValue::default()
            };
            lc.propose(|_| request.encode_to_vec(), Some(next))
                .await
                .unwrap();
            lc.sync().await.unwrap();

            env.runtime.sleep(Duration::from_secs(1)).await;
            assert!(failure.try_recv().is_err());
            assert!(next_failure.try_recv().is_err());
            assert_eq!(lc.applied_offset.get(), INVALID_OFFSET);

            new_term(&lc, 2).await.unwrap();
            let err = failure.await.unwrap().unwrap_err();
            assert!(
                matches!(err, LeaderError::NotApplied { offset: 0 }),
                "{err}"
            );
            let err = next_failure.await.unwrap().unwrap_err();
            assert!(
                matches!(err, LeaderError::NotApplied { offset: 1 }),
                "{err}"
            );
            assert_eq!(
                err.to_string(),
                "oxia: the term ended before applying the entry 1: oxia: resource unavailable"
            );
            assert_eq!(lc.applied_offset.get(), INVALID_OFFSET);
            Rc::into_inner(lc).unwrap().close().await.unwrap();
        });
    }
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let (failed, failure) = oneshot::channel();
        lc.propose(|_| vec![0xff], Some(failed)).await.unwrap();
        lc.sync().await.unwrap();
        env.runtime.sleep(Duration::from_secs(1)).await;
        Rc::into_inner(lc).unwrap().close().await.unwrap();
        let err = failure.await.unwrap().unwrap_err();
        assert!(
            matches!(err, LeaderError::NotApplied { offset: 0 }),
            "{err}"
        );
    });
    simulate(async |env| {
        let lc = env.leader(1).await;
        let value = "v".repeat(1024);
        for i in 0..200 {
            lc.write(puts(vec![put(format!("k{i:03}"), &value)]))
                .await
                .unwrap();
        }
        lc.close().await.unwrap();
        let env = env.cold();
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        let (b, mut b_failure) = oneshot::channel();
        let (c, mut c_failure) = oneshot::channel();
        let value = write_entry_value(puts(vec![put("k100", "b")]));
        lc.propose(|_| value, Some(b)).await.unwrap();
        let value = write_entry_value(puts(vec![put("c", "c")]));
        lc.propose(|_| value, Some(c)).await.unwrap();
        lc.sync().await.unwrap();
        let (ops, applied_offset) = (env.fs.ops(), lc.applied_offset.get());
        env.fs.fail_at(1);
        env.runtime.sleep(Duration::from_millis(10)).await;
        env.fs.stop_failing();
        assert!(env.fs.ops() > ops);
        assert!(b_failure.try_recv().is_err());
        assert!(c_failure.try_recv().is_err());
        assert_eq!(lc.applied_offset.get(), applied_offset);

        new_term(&lc, 3).await.unwrap();
        let err = b_failure.await.unwrap().unwrap_err();
        assert!(matches!(err, LeaderError::NotApplied { .. }), "{err}");
        let err = c_failure.await.unwrap().unwrap_err();
        assert!(matches!(err, LeaderError::NotApplied { .. }), "{err}");
        become_leader(&lc, 3, 1, &[]).await.unwrap();
        assert_eq!(read_value(&lc, "k100").await, Some(b"b".to_vec()));
        assert_eq!(read_value(&lc, "c").await, Some(b"c".to_vec()));
        assert_eq!(lc.commit_offset(), lc.wal.last_offset());
        assert_eq!(
            lc.db().unwrap().read_commit_offset().await.unwrap(),
            lc.wal.last_offset()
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
            let (failed, failure) = oneshot::channel();
            lc.propose(|_| LogEntryValue::default().encode_to_vec(), Some(failed))
                .await
                .unwrap();
            lc.sync().await.unwrap();
            env.runtime.sleep(Duration::from_secs(1)).await;
            Rc::into_inner(lc).unwrap().close().await.unwrap();
            failure.await.unwrap().unwrap_err();
        });
    });
    let retries = logs
        .iter()
        .filter(|line| {
            line.starts_with(
                "ERROR oxia_dataserver::controller::lead::leader_controller::apply: Failed to apply \
                 a committed entry, retrying namespace=\"default\" shard=1 term=1 offset=0 \
                 error=unknown proposal type retry_after=",
            )
        })
        .count();
    assert!(retries > 1, "{logs:#?}");
}

#[test]
fn test_leader_controller_retries_failed_apply() {
    let checksum = [Feature::FEATURE_DB_CHECKSUM];
    retries_each_failure(async |env, n| {
        let lc = env.open().await;
        new_term_with_features(&lc, 1, &checksum).await;
        become_leader(&lc, 1, 1, &checksum).await.unwrap();
        let lc = env.reopen_cold(lc).await;
        new_term_with_features(&lc, 2, &checksum).await;
        let request = BecomeLeaderRequest {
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
        let _ = Rc::into_inner(lc).unwrap().close().await;
        (failed, written.is_ok())
    });
}

#[test]
fn test_leader_controller_retries_failed_apply_from_wal() {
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
        let written = lc.write(puts(vec![request])).await;
        env.fs.stop_failing();
        let failed = env.fs.ops() - ops >= n;
        if let Ok(response) = &written {
            assert_eq!(
                response.puts[0].key.as_deref(),
                Some(format!("k100-{:020}", 1).as_bytes())
            );
        }
        let _ = Rc::into_inner(lc).unwrap().close().await;
        (failed, written.is_ok())
    });
}

#[test]
fn test_leader_controller_retries_failed_apply_past_wal_retention() {
    simulate(async |env| {
        let options = wal::FactoryOptions {
            base_dir: "wal".into(),
            log: wal::Options {
                segment_size: 128 * 1024,
                sync_data: true,
            },
            trimmer: wal::TrimmerOptions {
                retention: Duration::from_secs(3600),
                check_interval: Duration::from_millis(10),
            },
        };
        let env = Env {
            wal: wal::Factory::new(env.fs.clone(), env.runtime.clone(), options),
            ..env
        };
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        write(&lc, "b").await.unwrap();

        let failing = Failing::enable(BATCH_GET_NEW_ITER);
        let c = env.runtime.spawn({
            let lc = Rc::clone(&lc);
            async move { write(&lc, "c").await }
        });
        let d = env.runtime.spawn({
            let lc = Rc::clone(&lc);
            async move { write(&lc, "d").await }
        });
        env.eventually(|| quorum_commit_offset(&lc) == 3).await;

        env.runtime.sleep(Duration::from_secs(2 * 3600)).await;
        env.eventually(|| lc.wal.first_offset() > 0).await;
        assert_eq!(lc.wal.first_offset(), 1);
        assert_eq!(lc.commit_offset(), 1);

        drop(failing);
        c.await.unwrap();
        d.await.unwrap();
        assert_eq!(read_value(&lc, "c").await, Some(b"c".to_vec()));
        assert_eq!(read_value(&lc, "d").await, Some(b"d".to_vec()));

        env.eventually(|| lc.wal.first_offset() == 3).await;
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_retries_failed_apply_when_the_wal_cant_be_read() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            let unreadable = Failing::enable(READ_NEXT);
            let failing = Failing::enable(BATCH_GET_NEW_ITER);
            let written = env.runtime.spawn({
                let lc = Rc::clone(&lc);
                async move { write(&lc, "a").await }
            });
            env.runtime.sleep(Duration::from_secs(1)).await;
            drop(failing);
            env.runtime.sleep(Duration::from_secs(1)).await;
            assert_eq!(lc.commit_offset(), INVALID_OFFSET);

            drop(unreadable);
            written.await.unwrap();
            assert_eq!(read_value(&lc, "a").await, Some(b"a".to_vec()));
            lc.close().await.unwrap();
        });
    });
    assert!(
        logs.iter().any(
            |line| line.contains("Failed to apply a committed entry, retrying")
                && line.contains("failed to read wal entry")
        ),
        "{logs:#?}"
    );
}

fn retries_each_failure(test: impl AsyncFn(&Env, u64) -> (bool, bool)) {
    let mut retried = 0;
    for n in 1.. {
        let (mut failed, mut written) = (false, false);
        let logs = capture_logs(|| {
            (failed, written) = simulate(async |env| test(&env, n).await);
        });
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

fn quorum_commit_offset(lc: &Lc) -> i64 {
    lc.state
        .borrow()
        .leading
        .as_ref()
        .unwrap()
        .tracker
        .commit_offset()
}
