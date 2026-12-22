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

use crate::controller::term::TermConfig;
use buffa::Message;
use bytes::Bytes;

use std::rc::Rc;

use oxia_error::Code;

use super::super::error::FollowerError;
use super::fixtures::*;
use crate::controller::term::Role;
use oxia_db::INVALID_TERM;
use oxia_stream::stream::ToCaller;
use oxia_wal::INVALID_OFFSET;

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
        assert_eq!(fc.role(), Role::Follower);
        stream.end().await.unwrap();

        let chunks = env.snapshot_chunks(1).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();

        let status = get_status(&fc).unwrap();
        assert_eq!(status.role, Role::Follower);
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
        assert_eq!(status.role, Role::Fenced);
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
        assert_eq!(fc.role(), Role::NotMember);
        assert_eq!(fc.term(), INVALID_TERM);

        let chunks = env.snapshot_chunks(5).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        assert_eq!(fc.role(), Role::Follower);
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
        assert_eq!(fc.role(), Role::Follower);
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

        let config = TermConfig {
            notifications_enabled: true,
            key_sorting: None,
            ..TermConfig::default()
        };
        new_term_with(&fc, 5, &config).await.unwrap();
        assert_eq!(fc.role(), Role::Fenced);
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
        assert_eq!(fc.role(), Role::Fenced);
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
        assert_eq!(fc.role(), Role::Fenced);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_install_snapshot_recovers_from_failures() {
    logged_test(|runtime| async move {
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
                        assert_eq!(fc.role(), Role::Follower);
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
        let env = Env::sim(runtime.clone());
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let chunks = env.snapshot_chunks(1).await;
        fc.wal.close().await.unwrap();
        match env.install_snapshot(&fc, &chunks).await {
            Err(FollowerError::Unavailable { context, .. }) => {
                assert_eq!(context, "failed to clear WAL");
            }
            result => panic!("{:?}", result.err()),
        }
        let _ = fc.close().await;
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
        assert_eq!(fc.role(), Role::Fenced);
        fc.close().await.unwrap();
    });
}
