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

use buffa::Message;
use bytes::Bytes;
use oxia_proto::replication::{NewTermOptions, NewTermRequest};

use std::path::Path;
use std::rc::Rc;

use oxia_error::Code;
use oxia_proto::replication::{KeySortingType, ServingStatus};

use super::super::error::FollowerError;
use super::fixtures::*;
use crate::router::stream::ToCaller;
use oxia_db::INVALID_TERM;
use oxia_db::kvstore::tests::{DirFs, Op};
use oxia_wal::{self as wal, INVALID_OFFSET};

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

/// As Go's `TestFollower_FailedSnapshotInstall`, but for what a failed install
/// leaves: Go's follower has no entry, and this one keeps its database, whose
/// next entries it takes from a leader that has them.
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
        assert_eq!((status.head_offset, status.commit_offset), (99, 99));
        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(head(&res), (INVALID_TERM, 99));
        assert_eq!(read_value(&fc, "key-7").await.as_deref(), Some("value-7"));

        let stream = env.append_entries(&fc, 2);
        let mut append = add_request(2, 100, &[("a", "100")], 100);
        append.cumulative_acks_supported = true;
        stream.add_request(append).await;
        assert_eq!(stream.get_response().await, 100);
        env.eventually(|| fc.commit_offset() == 100).await;
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("100"));
        stream.end().await.unwrap();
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
                        // The database that it had, or the leader's
                        let offset = fc.db().unwrap().read_commit_offset().await.unwrap();
                        let kept = (offset != INVALID_OFFSET).then(|| offset.to_string());
                        let (a, key) = match offset {
                            99 => (None, Some("value-7")),
                            _ => (kept.as_deref(), None),
                        };
                        assert_eq!(read_value(&fc, "a").await.as_deref(), a, "{n}");
                        assert_eq!(read_value(&fc, "key-7").await.as_deref(), key, "{n}");
                        assert!(offset >= 1 || !with_records, "{n}: {offset}");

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

/// On disk, where a store is locked while it is open, the follower opens its
/// own database again after an install that fails at any step before the
/// leader's is in its place.
#[test]
fn test_follower_controller_install_snapshot_keeps_the_database_on_disk() {
    on_disk("follower-failed-install", async |env| {
        let fc = env.follower_with_records().await;
        let chunks = env.snapshot_chunks(1).await;
        for failing in [Op::List, Op::Mkdir, Op::Create, Op::SyncDir, Op::Rename] {
            env.fs.fail_when(move |op, path| {
                op == failing && path.iter().any(|dir| dir == "install")
            });
            env.install_snapshot(&fc, &chunks).await.unwrap_err();
            env.fs.heal();
            assert_eq!(fc.commit_offset(), 1, "{failing:?}");
            let a = read_value(&fc, "a").await;
            assert_eq!(a.as_deref(), Some("1"), "{failing:?}");
        }

        env.install_snapshot(&fc, &chunks).await.unwrap();
        assert_eq!(read_value(&fc, "a").await, None);
        assert_eq!(read_value(&fc, "key-7").await.as_deref(), Some("value-7"));
        fc.close().await.unwrap();
    });
}

/// A crash of the machine at any operation of an install leaves the follower
/// with the database that it had or with the leader's, whole, and with its
/// term. The leader can install its snapshot again.
#[test]
fn test_follower_controller_install_snapshot_survives_a_crash() {
    let base_dir = Path::new("");
    let chunks = run_on(DirFs::default(), base_dir, async |env| {
        env.snapshot_chunks(1).await
    });
    let mut installed = Vec::new();
    let mut acknowledged = false;
    for n in 1.. {
        let fs = DirFs::default();
        run_on(fs.clone(), base_dir, async |env| {
            let fc = env.follower_with_records().await;
            let (_caller, end, _sender) = env.send_snapshot(&chunks);
            let install = env.fs.stop_at(n, fc.install_snapshot(end)).await;
            acknowledged = install.map(Result::unwrap).is_some();
            env.crash(fc);
        });

        let new = run_on(fs, base_dir, async |env| {
            let fc = env.open().await;
            assert_eq!((fc.status(), fc.term()), (ServingStatus::FENCED, 1), "{n}");
            let status = get_status(&fc).unwrap();
            let new = status.commit_offset == 99;
            let (offset, a, key) = match new {
                true => (99, None, Some("value-7")),
                false => (1, Some("1"), None),
            };
            assert_eq!((status.head_offset, status.commit_offset), (offset, offset));
            assert_eq!(read_value(&fc, "a").await.as_deref(), a, "{n}");
            assert_eq!(read_value(&fc, "key-7").await.as_deref(), key, "{n}");

            env.install_snapshot(&fc, &chunks).await.unwrap();
            assert_eq!(read_value(&fc, "key-7").await.as_deref(), Some("value-7"));
            fc.close().await.unwrap();
            new
        });
        installed.push(new);
        if acknowledged {
            break;
        }
    }
    // The database that it had until one of the operations, and the leader's
    // from it on
    assert!(installed.is_sorted(), "{installed:?}");
    assert_eq!((installed[0], installed.last()), (false, Some(&true)));
}

/// A follower that is killed at any operation of an install can go on with a
/// leader whose log has the entries after its head: none is missing between
/// its database and its log, whose files the install removes one by one.
#[test]
fn test_follower_controller_install_snapshot_killed_follower_catches_up() {
    let base_dir = Path::new("");
    let chunks = run_on(DirFs::default(), base_dir, async |env| {
        env.snapshot_chunks(1).await
    });
    // Two entries in a segment
    let small_segments = |env: &Env| {
        let options = wal::FactoryOptions {
            base_dir: "wal".into(),
            log: wal::Options {
                segment_size: 64,
                sync_data: true,
            },
            ..wal::FactoryOptions::default()
        };
        wal::Factory::new(env.fs.clone(), env.runtime.clone(), options)
    };
    let mut heads = Vec::new();
    for n in 1.. {
        let fs = DirFs::default();
        let acknowledged = run_on(fs.clone(), base_dir, async |mut env| {
            env.wal = small_segments(&env);
            let fc = env.follower_with_records().await;
            append(&fc, 1, 2..10).await;
            let (_caller, end, _sender) = env.send_snapshot(&chunks);
            let install = env.fs.stop_at(n, fc.install_snapshot(end)).await;
            install.map(Result::unwrap).is_some()
        });

        let head = run_on(fs, base_dir, async |mut env| {
            env.wal = small_segments(&env);
            let fc = env.open().await;
            let (_, head) = head(&new_term(&fc, 2).await.unwrap());
            let stream = env.append_entries(&fc, 2);
            for offset in head + 1..=100 {
                let kvs = [("b", &*offset.to_string())];
                stream.add_request(add_request(2, offset, &kvs, 100)).await;
            }
            env.eventually(|| fc.commit_offset() == 100).await;
            assert_eq!(read_value(&fc, "b").await.as_deref(), Some("100"), "{n}");
            stream.end().await.unwrap();
            fc.close().await.unwrap();
            head
        });
        heads.push(head);
        if acknowledged {
            break;
        }
    }
    heads.dedup();
    assert_eq!(heads, [9, 7, 5, 3, 1, 99]);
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
        assert_eq!(fc.status(), ServingStatus::FENCED);
        fc.close().await.unwrap();
    });
}
