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

use std::time::Duration;

use buffa::Message;
use bytes::Bytes;
use oxia_proto::replication::{NewTermOptions, NewTermRequest};

use std::rc::Rc;

use oxia_common::rpc::grpc::Code;
use oxia_proto::replication::{KeySortingType, ServingStatus};

use super::super::error::FollowerError;
use super::fixtures::*;
use crate::db::INVALID_TERM;
use crate::router::stream::ToCaller;
use crate::wal::INVALID_OFFSET;

#[test]
fn test_follower_handle_snapshot() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], 0))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        stream.end().await.unwrap();

        let chunks = env.snapshot_chunks(1).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();

        let status = get_status(&fc).unwrap();
        assert_eq!(status.status.as_known(), Some(ServingStatus::FOLLOWER));
        assert_eq!(status.term, 1);
        assert_eq!(status.head_offset, 99);
        assert_eq!(status.commit_offset, 99);

        assert_eq!(read_value(&fc, "a").await, None);
        assert_eq!(read_value(&fc, "b").await, None);
        for i in 0..100 {
            let value = read_value(&fc, &format!("key-{i}")).await;
            assert_eq!(value, Some(format!("value-{i}")));
        }
        assert_eq!(fc.wal.last_offset(), INVALID_OFFSET);
        fc.close().await.unwrap();

        let fc = env.open().await;
        let status = get_status(&fc).unwrap();
        assert_eq!(status.status.as_known(), Some(ServingStatus::FENCED));
        assert_eq!(status.term, 1);
        assert_eq!(status.head_offset, 99);
        assert_eq!(status.commit_offset, 99);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_snapshot_recovery_from_not_member() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        assert_eq!(fc.term(), INVALID_TERM);

        let chunks = env.snapshot_chunks(5).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        assert_eq!(fc.term(), 5);
        assert_eq!(fc.commit_offset(), 99);
        for i in 0..100 {
            assert!(read_value(&fc, &format!("key-{i}")).await.is_some());
        }
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_new_term_after_snapshot() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let chunks = env.snapshot_chunks(1).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(head(&res), (INVALID_TERM, 99));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_failed_snapshot_install() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let chunks = env.snapshot_chunks(1).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        let status = get_status(&fc).unwrap();
        assert_eq!((status.head_offset, status.commit_offset), (99, 99));

        let (caller, end) = env.open_stream(SEND_SNAPSHOT, 1);
        let install = {
            let fc = Rc::clone(&fc);
            env.runtime
                .spawn(async move { fc.install_snapshot(end).await })
        };
        caller.credit().await;
        caller.send(Bytes::from(chunks[0].encode_to_vec()));
        env.eventually(|| {
            let status = get_status(&fc).unwrap();
            status.head_offset == INVALID_OFFSET && status.commit_offset == INVALID_OFFSET
        })
        .await;
        drop(caller);
        let err = install.await.unwrap_err();
        assert!(matches!(err, FollowerError::Unavailable { .. }), "{err}");

        let status = get_status(&fc).unwrap();
        assert_eq!(status.head_offset, INVALID_OFFSET);
        assert_eq!(status.commit_offset, INVALID_OFFSET);
        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(head(&res), (INVALID_TERM, INVALID_OFFSET));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_handle_snapshot_with_wrong_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], 0))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        stream.end().await.unwrap();

        let chunks = env.snapshot_chunks(2).await;
        let (err, status) = env.install_snapshot_with_status(&fc, &chunks).await;
        let err = err.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 2,
                    current: 1
                }
            ),
            "{err}"
        );
        assert_eq!(status.code(), Code::FailedPrecondition);

        let request = NewTermRequest {
            term: 5,
            options: NewTermOptions {
                enable_notifications: true,
                key_sorting: KeySortingType::UNKNOWN.into(),
                ..NewTermOptions::default()
            }
            .into(),
            ..NewTermRequest::default()
        };
        new_term_with(&fc, &request).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 5);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_install_snapshot_ends_on_empty_stream() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let (result, status) = env.install_snapshot_with_status(&fc, &[]).await;
        result.unwrap();
        assert_eq!(status.code(), Code::Ok);
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_install_snapshot_rejects_an_invalid_chunk() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let (caller, end) = env.open_stream(SEND_SNAPSHOT, 1);
        let install = {
            let fc = Rc::clone(&fc);
            env.runtime
                .spawn(async move { fc.install_snapshot(end).await })
        };
        caller.credit().await;
        caller.send(Bytes::from_static(&[0xff]));
        let err = install.await.unwrap_err();
        assert!(matches!(err, FollowerError::InvalidMessage(_)), "{err}");
        assert!(
            matches!(caller.next().await, ToCaller::Close(status) if status.code() == Code::Internal)
        );
        assert_eq!(fc.status(), ServingStatus::FENCED);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_install_snapshot_recovers_from_failures() {
    dst_test(|runtime| async move {
        let mut contexts = Vec::new();
        for with_records in [false, true] {
            for n in 1.. {
                let failed = {
                    let env = Env::sim(runtime.clone());
                    let fc = if with_records {
                        let fc = env.follower_with_records().await;
                        apply(&fc.db().unwrap(), &entry(1, 2)).await;
                        fc
                    } else {
                        let fc = env.open().await;
                        new_term(&fc, 1).await.unwrap();
                        fc
                    };
                    let chunks = env.snapshot_chunks(1).await;
                    env.fs.fail_at(n);
                    let result = env.install_snapshot(&fc, &chunks).await;
                    env.fs.stop_failing();
                    if result.is_err() {
                        env.install_snapshot(&fc, &chunks).await.unwrap();
                        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
                        assert_eq!(fc.commit_offset(), 99);
                        assert_eq!(read_value(&fc, "key-7").await.as_deref(), Some("value-7"));
                        assert_eq!(read_value(&fc, "a").await, None);
                    }
                    fc.close().await.unwrap();
                    result.err()
                };
                match failed {
                    Some(FollowerError::Unavailable { context, .. }) => contexts.push(context),
                    Some(err) => panic!("{n}: {err}"),
                    None => break,
                }
            }
        }
        for context in [
            "failed to close Database",
            "failed to clear WAL",
            "failed to create snapshot loader",
            "failed to add snapshot chunk",
            "failed to complete snapshot",
            "failed to initialize database",
        ] {
            assert!(
                contexts.iter().any(|c| c == context),
                "{context}: {contexts:?}"
            );
        }
    });
}

#[test]
fn test_follower_controller_install_snapshot_fails_to_recover_database() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let kv = env.leader_kv.new_kv(NAMESPACE, SHARD, None).await.unwrap();
        let mut batch = kv.write_batch();
        batch.put(b"__oxia/term", &[0xff, 0xff]).unwrap();
        batch.commit().await.unwrap();
        kv.close().await.unwrap();
        let chunks = env.leader_chunks(1).await;

        let err = env.install_snapshot(&fc, &chunks).await.unwrap_err();
        assert!(
            matches!(&err, FollowerError::Unavailable { context, .. } if context == "failed to initialize database"),
            "{err}"
        );
        assert!(fc.db.borrow().is_none());
        delete(&fc, 1).await.unwrap();
    });
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_follower_controller_install_snapshot_fails_when_the_leader_is_gone() {
    dst_test(|runtime| async move {
        let mut failed = false;
        for (k, n) in (3..=8).flat_map(|k| (1..=20).map(move |n| (k, n))) {
            failed |= {
                let env = Env::sim(runtime.clone());
                let fc = env.open().await;
                new_term(&fc, 1).await.unwrap();
                let chunks = env.snapshot_chunks(1).await;
                let (caller, end) = env.open_stream(SEND_SNAPSHOT, 1);
                let handler = {
                    let fc = Rc::clone(&fc);
                    env.runtime
                        .spawn(async move { fc.install_snapshot(end).await })
                };
                for chunk in chunks {
                    caller.credit().await;
                    caller.send(Bytes::from(chunk.encode_to_vec()));
                }
                caller.credit().await;
                caller.half_close();
                for _ in 0..k {
                    yield_now().await;
                }
                env.fs.pause_at(n);
                yield_now().await;
                drop(caller);
                let result = handler.await;
                let unanswered = matches!(
                    result,
                    Err(FollowerError::Unavailable { context, .. }) if context == "failed to send snapshot response"
                );
                if unanswered {
                    assert_eq!(fc.commit_offset(), 99);
                    assert_ne!(fc.status(), ServingStatus::FOLLOWER);
                }
                fc.close().await.unwrap();
                unanswered
            };
        }
        assert!(failed);
    });
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_follower_install_snapshot_while_applying_entries() {
    install_snapshot_while_applying_entries(99);
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_follower_install_snapshot_below_applied_entries() {
    install_snapshot_while_applying_entries(4);
}

fn install_snapshot_while_applying_entries(last: i64) {
    dst_test(move |runtime| async move {
        let logs = capture_logs();
        let cases = [true, false].map(|restarted| [5, 10, 15].map(|n| (restarted, n)));
        for (restarted, n) in cases.into_iter().flatten() {
            let env = Env::sim(runtime.clone());
            let mut fc = env.replicating_follower().await;
            env.append_uncommitted_entries(&fc, 20).await;
            if restarted {
                fc.close().await.unwrap();
                fc = env.open().await;
                truncate(&fc, 1, 1, 19).await.unwrap();
            }
            let chunks = env.snapshot_chunks_up_to(1, last).await;
            let stream = env.append_entries(&fc, 1);
            env.fs.pause_at(n);
            stream
                .add_request(add_request(1, 20, &[("b", "20")], 19))
                .await;
            assert_eq!(stream.get_response().await, 20);
            assert!(matches!(
                stream.cancel().await,
                Err(FollowerError::Canceled)
            ));
            env.install_snapshot(&fc, &chunks).await.unwrap();
            env.runtime.sleep(Duration::from_secs(1)).await;
            assert_eq!(fc.commit_offset(), last);
            let db_commit_offset = fc.db().unwrap().read_commit_offset().await;
            assert_eq!(db_commit_offset.unwrap(), last);
            assert_eq!(read_value(&fc, "a").await, None);
            assert_eq!(read_value(&fc, "b").await, None);
            let key = format!("key-{last}");
            let value = format!("value-{last}");
            assert_eq!(read_value(&fc, &key).await, Some(value));

            let stream = env.append_entries(&fc, 1);
            let mut append = add_request(1, last + 1, &[("b", "next")], last);
            append.cumulative_acks_supported = true;
            stream.add_request(append).await;
            assert_eq!(stream.get_response().await, last + 1);
            env.runtime.sleep(Duration::from_secs(1)).await;
            assert_eq!(fc.commit_offset(), last);
            stream.add_request(advertisement(last + 1)).await;
            env.eventually(|| fc.commit_offset() == last + 1).await;
            assert_eq!(read_value(&fc, "b").await.as_deref(), Some("next"));
            fc.close().await.unwrap();
            stream.join().await.unwrap_err();
        }
        let discarded = "Discarded the committed entries read before the snapshot install";
        let logs = logs.lines("follower_controller");
        assert!(logs.iter().any(|line| line.contains(discarded)));
    });
}

#[test]
fn test_follower_controller_install_snapshot_fails_when_first_chunk_fails() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let (caller, end) = env.open_stream(SEND_SNAPSHOT, 1);
        drop(caller);
        let err = fc.install_snapshot(end).await.unwrap_err();
        assert!(
            matches!(
                &err,
                FollowerError::Unavailable { context, .. }
                    if context == "failed to read first snapshot chunk"
            ),
            "{err}"
        );
        assert_eq!(fc.status(), ServingStatus::FENCED);
        fc.close().await.unwrap();
    });
}
