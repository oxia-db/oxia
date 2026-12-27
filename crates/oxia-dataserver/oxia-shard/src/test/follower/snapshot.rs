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

use crate::{NewTermConfig, Role, Shard};
use buffa::Message;
use bytes::Bytes;

use std::path::Path;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use oxia_async::CancellationToken;
use oxia_error::Code;

use super::fixtures::*;
use crate::error::ShardError;
use crate::log::tests::{TempDir, assert_v1, copy_go_wal, shard_dir};
use crate::rpc::{LocalClient, Stream};
use crate::shard::{ShardRole, ShardState};
use oxia_db::kvstore::tests::{DirFs, Op};
use oxia_db::tests::{commit_offset, poll_now, put_raw};
use oxia_db::{Database, INVALID_OFFSET, INVALID_TERM};
use roble::Fs;
use roble::sim::SimFs;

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
        assert_eq!(fc.role().await, Role::Follower);
        stream.end().await.unwrap();

        let chunks = env.snapshot_chunks(1).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();

        let status = get_status(&fc).await.unwrap();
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
        assert_eq!(fc.log().await.last_offset(), INVALID_OFFSET);
        fc.close().await.unwrap();

        let fc = env.open().await;
        let status = get_status(&fc).await.unwrap();
        assert_eq!(status.role, Role::Fenced);
        assert_eq!(status.term, 1);
        assert_eq!(status.head_offset, 99);
        assert_eq!(status.commit_offset, 99);
        fc.close().await.unwrap();
    });
}

/// The log that a snapshot install deletes is created again, at the entry
/// after the snapshot, in the Go WAL's format: a shard that the Go server
/// wrote can still go back to it.
#[test]
fn test_follower_recreates_its_log_in_the_go_format_after_a_snapshot() {
    simulate(async |env| {
        let dir = shard_dir(&env.wal_dir.0, SHARD);
        copy_go_wal(SHARD, &dir);
        let fc = env.open().await;
        assert_eq!(fc.log().await.last_offset(), 19);
        new_term(&fc, 1).await.unwrap();
        let chunks = env.snapshot_chunks(1).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        // Empty, at the entry after the snapshot
        assert_eq!(fc.log().await.next_offset(), 100);
        assert_eq!(fc.log().await.last_offset(), INVALID_OFFSET);

        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 100, &[("c", "100")], 100))
            .await;
        // The first ack of an empty log is that of offset 0
        while stream.get_response().await < 100 {}
        let names = assert_v1(&dir);
        assert!(names.iter().any(|name| name == "100.txnx"), "{names:?}");
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    });
}

#[test]
fn test_follower_snapshot_recovery_from_not_member() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.role().await, Role::NotMember);
        assert_eq!(fc.term().await, INVALID_TERM);

        let chunks = env.snapshot_chunks(5).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        assert_eq!(fc.role().await, Role::Follower);
        assert_eq!(fc.term().await, 5);
        assert_eq!(fc.applied_offset().await, 99);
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

/// As Go's `TestFollower_FailedSnapshotInstall`: a failed install leaves the
/// follower its database, whose next entries it takes from a leader that has
/// them.
#[test]
fn test_follower_failed_snapshot_install() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let chunks = env.snapshot_chunks(1).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        let status = get_status(&fc).await.unwrap();
        assert_eq!((status.head_offset, status.commit_offset), (99, 99));

        let (caller, requests, replies) = LocalClient::open(AHEAD);
        let install = {
            let fc = Rc::clone(&fc);
            env.runtime
                .spawn(async move { install(&fc, None, requests, replies).await })
        };
        caller.send(chunks[0].encode_to_vec()).await;
        a_chunk_is_loaded(&env).await;
        drop(caller);
        let err = install.await.unwrap_err();
        assert!(matches!(err, ShardError::Unavailable { .. }), "{err}");

        let status = get_status(&fc).await.unwrap();
        assert_eq!((status.head_offset, status.commit_offset), (99, 99));
        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(head(&res), (INVALID_TERM, 99));
        assert_eq!(read_value(&fc, "key-7").await.as_deref(), Some("value-7"));

        let stream = env.append_entries(&fc, 2);
        let mut append = add_request(2, 100, &[("a", "100")], 100);
        append.cumulative_acks_supported = true;
        stream.add_request(append).await;
        assert_eq!(stream.get_response().await, 100);
        env.eventually(async || fc.applied_offset().await == 100)
            .await;
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("100"));
        stream.end().await.unwrap();
        fc.close().await.unwrap();
    });
}

/// An install that ends before the snapshot is whole leaves the member all that it had, whether its
/// leader goes away or a later term cuts it, which doesn't wait for it: the entries that it
/// acknowledged, even those that its database hasn't applied, and the commit offset that its leader
/// told it. With less, an election could lose an entry that it helped to commit. Not in the Go
/// tests: there, the log goes at the first chunk, and a new term waits for the install.
#[test]
fn test_follower_failed_snapshot_install_leaves_what_the_member_acknowledged() {
    for (told, is_cut) in [(0, false), (0, true), (5, false), (5, true)] {
        simulate(async move |env| {
            let fc = env.replicating_follower().await;
            env.append_uncommitted_entries(&fc, 3).await;
            let stream = env.append_entries(&fc, 1);
            stream.add_request(advertisement(told)).await;
            let applied = told.min(2);
            env.eventually(async || fc.applied_offset().await == applied)
                .await;
            stream.end().await.unwrap();
            let checkpoint = fc.checkpoint().await.unwrap();
            checkpoint.snapshot.close().await.unwrap();

            let chunks = env.snapshot_chunks(1).await;
            let (leader, requests, replies) = LocalClient::open(AHEAD);
            let installing = {
                let fc = Rc::clone(&fc);
                env.runtime
                    .spawn(async move { install(&fc, None, requests, replies).await })
            };
            leader.send(chunks[0].encode_to_vec()).await;
            a_chunk_is_loaded(&env).await;
            // The status is the one from before the install: the member still follows
            let status = poll_now(get_status(&fc));
            let Poll::Ready(Ok(status)) = status else {
                panic!("{status:?}");
            };
            assert_eq!((status.term, status.role), (1, Role::Follower));
            assert_eq!((status.head_offset, status.commit_offset), (2, applied));
            let _leader = is_cut.then_some(leader);

            let fenced = new_term(&fc, 2).await.unwrap();
            assert_eq!((head(&fenced), fenced.commit_offset), ((1, 2), told));
            let err = installing.await.unwrap_err();
            assert!(
                matches!(
                    &err,
                    ShardError::Unavailable { context, .. }
                        if context == "failed to read snapshot chunk"
                ),
                "{err}"
            );
            assert_eq!(err.status().code(), Code::Unavailable);
            assert_eq!((fc.role().await, fc.term().await), (Role::Fenced, 2));
            let last = applied.to_string();
            assert_eq!(read_value(&fc, "a").await.as_deref(), Some(&*last));
            // It is the same database, and the files of the snapshot are gone
            fc.with_database(checkpoint.generation, async |_: &Path| ())
                .await
                .unwrap();
            assert!(!is_loading(&env).await);
            fc.close().await.unwrap();
        });
    }
}

/// So does a leader that ends its stream in the middle of a file. Not in the Go tests.
#[test]
fn test_follower_unfinished_snapshot_leaves_what_the_member_acknowledged() {
    simulate(async |env| {
        let fc = env.replicating_follower().await;
        env.append_uncommitted_entries(&fc, 3).await;
        let mut chunks = env.snapshot_chunks(1).await;
        chunks.last_mut().unwrap().chunk_count = 2;

        let err = env.install_snapshot(&fc, &chunks).await.unwrap_err();
        assert!(
            err.to_string().starts_with("failed to complete snapshot: "),
            "{err}"
        );
        assert_eq!(head(&new_term(&fc, 2).await.unwrap()), (1, 2));
        fc.close().await.unwrap();
    });
}

/// The next snapshot of the same leader takes the place of the one before, whose connection may be
/// dead: the leader gave up on it. One of a leader that doesn't say its term, which may be an
/// earlier one, takes the place of none. Not in the Go tests.
#[test]
fn test_follower_next_snapshot_of_its_leader_replaces_the_one_under_way() {
    simulate(async |env| {
        let fc = env.replicating_follower().await;
        env.append_uncommitted_entries(&fc, 1).await;
        let chunks = env.snapshot_chunks(1).await;
        let install_of = |term, requests, replies| {
            let fc = Rc::clone(&fc);
            env.runtime.spawn(async move {
                let installed = fc.install_snapshot(NAMESPACE, term, None, requests, replies);
                installed.await
            })
        };
        let (dead, requests, replies) = LocalClient::open(AHEAD);
        let first = install_of(1, requests, replies);
        dead.send(chunks[0].encode_to_vec()).await;
        a_chunk_is_loaded(&env).await;

        let (_unknown, requests, replies) = LocalClient::open(AHEAD);
        let last = install_of(INVALID_TERM, requests, replies);
        oxia_rt::sleep(Duration::from_millis(50)).await;
        assert!(is_loading(&env).await, "it ended the one of another leader");

        let (_caller, (requests, replies), _sender) = env.send_snapshot(&chunks);
        install_of(1, requests, replies).await.unwrap();
        for replaced in [first, last] {
            let err = replaced.await.unwrap_err();
            assert!(matches!(err, ShardError::Unavailable { .. }), "{err}");
        }
        assert_eq!(
            (fc.role().await, fc.applied_offset().await),
            (Role::Follower, 99)
        );
        assert_eq!(read_value(&fc, "key-7").await.as_deref(), Some("value-7"));
        fc.close().await.unwrap();
    });
}

/// The next stream of the leader ends its install too: a leader whose log still has every entry
/// tries it after a snapshot that failed. A member without files then hears at once that it needs
/// one. Not in the Go tests.
#[test]
fn test_follower_next_stream_of_its_leader_ends_the_install_under_way() {
    for has_term in [true, false] {
        simulate(async move |env| {
            let fc = env.open().await;
            if has_term {
                new_term(&fc, 1).await.unwrap();
            }
            let chunks = env.snapshot_chunks(1).await;
            let (dead, requests, replies) = LocalClient::open(AHEAD);
            let installing = env.runtime.spawn({
                let fc = Rc::clone(&fc);
                async move {
                    let installed = fc.install_snapshot(NAMESPACE, 1, None, requests, replies);
                    installed.await
                }
            });
            dead.send(chunks[0].encode_to_vec()).await;
            a_chunk_is_loaded(&env).await;

            let stream = env.append_entries(&fc, 1);
            stream
                .add_request(add_request(1, 0, &[("a", "0")], INVALID_OFFSET))
                .await;
            let err = installing.await.unwrap_err();
            assert!(matches!(err, ShardError::Unavailable { .. }), "{err}");
            if has_term {
                assert_eq!(stream.get_response().await, 0);
                stream.end().await.unwrap();
            } else {
                let err = stream.join().await.unwrap_err();
                assert!(matches!(err, ShardError::NotMember), "{err}");
            }
            fc.close().await.unwrap();
        });
    }
}

/// The deletion of the shard ends an install too: a split that starts over deletes members that may
/// still be installing. Not in the Go tests.
#[test]
fn test_follower_delete_ends_the_install_of_a_snapshot() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let (_leader, requests, replies) = LocalClient::open(AHEAD);
        let installing = {
            let fc = Rc::clone(&fc);
            env.runtime
                .spawn(async move { install(&fc, None, requests, replies).await })
        };
        oxia_rt::sleep(Duration::from_millis(10)).await;

        delete(&fc, 1).await.unwrap();
        let err = installing.await.unwrap_err();
        assert!(matches!(err, ShardError::Unavailable { .. }), "{err}");
    });
}

/// An install of an earlier term is refused at once, rather than wait for its first chunk, whose
/// leader may be gone. Not in the Go tests.
#[test]
fn test_follower_install_snapshot_of_an_earlier_term_does_not_wait_for_a_chunk() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 2).await.unwrap();
        let (_leader, requests, replies) = LocalClient::open(AHEAD);
        let installed = fc.install_snapshot(NAMESPACE, 1, None, requests, replies);
        let installed = oxia_rt::timeout(Duration::from_secs(10), installed).await;
        let err = installed.expect("it waits for a chunk").unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::InvalidTerm {
                    term: 1,
                    current: 2
                }
            ),
            "{err}"
        );
        assert_eq!(fc.role().await, Role::Fenced);
        fc.close().await.unwrap();
    });
}

/// A term before the shard's ends nothing, even if it comes before the shard knows its own, as it
/// opens for a leader that doesn't say its term. Not in the Go tests.
#[test]
fn test_follower_new_term_of_an_earlier_term_waits_for_the_install() {
    simulate(async |env| {
        env.write_db(5, 0..2).await;
        let chunks = env.snapshot_chunks(5).await;
        let fc = env.shard();
        let (_leader, (requests, replies), _sender) = env.send_snapshot(&chunks);
        let mut installing = pin!(install(&fc, None, requests, replies));
        let mut late = pin!(new_term(&fc, 4));
        assert!(poll_now(installing.as_mut()).is_pending());
        assert!(poll_now(late.as_mut()).is_pending());

        installing.await.unwrap();
        let err = late.await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::InvalidTerm {
                    term: 4,
                    current: 5
                }
            ),
            "{err}"
        );
        assert_eq!(
            (fc.role().await, fc.applied_offset().await),
            (Role::Follower, 99)
        );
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
        assert_eq!(fc.role().await, Role::Follower);
        stream.end().await.unwrap();

        let chunks = env.snapshot_chunks(2).await;
        let err = env.install_snapshot(&fc, &chunks).await;
        let err = err.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::InvalidTerm {
                    term: 2,
                    current: 1
                }
            ),
            "{err}"
        );
        assert_eq!(err.status().code(), Code::FailedPrecondition);

        let config = NewTermConfig {
            notifications_enabled: true,
            key_sorting: None,
            ..NewTermConfig::default()
        };
        new_term_with(&fc, 5, &config).await.unwrap();
        assert_eq!(fc.role().await, Role::Fenced);
        assert_eq!(fc.term().await, 5);
        fc.close().await.unwrap();
    });
}

/// Whether an install has a file of its snapshot on disk, beside the database.
async fn is_loading<F: Fs + 'static>(env: &Env<F>) -> bool {
    let staged = format!("data/snapshots/shard-{SHARD}/install");
    let files = env.fs.list(Path::new(&staged)).await;
    files.is_ok_and(|files| !files.is_empty())
}

/// Waits until an install [is loading](is_loading).
async fn a_chunk_is_loaded<F: Fs + 'static>(env: &Env<F>) {
    env.eventually(async || is_loading(env).await).await;
}

#[test]
fn test_follower_controller_install_snapshot_ends_on_empty_stream() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let result = env.install_snapshot(&fc, &[]).await;
        result.unwrap();
        assert_eq!(fc.role().await, Role::Fenced);
        assert_eq!(fc.term().await, 1);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_install_snapshot_rejects_an_invalid_chunk() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let (caller, requests, replies) = LocalClient::open(AHEAD);
        let install = {
            let fc = Rc::clone(&fc);
            env.runtime
                .spawn(async move { install(&fc, None, requests, replies).await })
        };
        caller.send(Bytes::from_static(&[0xff])).await;
        let err = install.await.unwrap_err();
        assert!(matches!(err, ShardError::InvalidMessage(_)), "{err}");
        assert_eq!(err.status().code(), Code::Internal);
        assert!(caller.next().await.is_none());
        assert_eq!(fc.role().await, Role::Fenced);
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
                        // An entry for the close to flush
                        let stream = env.append_entries(&fc, 1);
                        stream
                            .add_request(add_request(1, 2, &[("a", "2")], 2))
                            .await;
                        assert_eq!(stream.get_response().await, 2);
                        env.eventually(async || fc.applied_offset().await == 2)
                            .await;
                        stream.end().await.unwrap();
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
                        let offset = commit_offset(&fc.db().await.unwrap()).await;
                        let kept = (offset != INVALID_OFFSET).then(|| offset.to_string());
                        let (a, key) = match offset {
                            99 => (None, Some("value-7")),
                            _ => (kept.as_deref(), None),
                        };
                        assert_eq!(read_value(&fc, "a").await.as_deref(), a, "{n}");
                        assert_eq!(read_value(&fc, "key-7").await.as_deref(), key, "{n}");
                        assert!(offset >= 1 || !with_records, "{n}: {offset}");

                        env.install_snapshot(&fc, &chunks).await.unwrap();
                        assert_eq!(fc.role().await, Role::Follower);
                        assert_eq!(fc.applied_offset().await, 99);
                        assert_eq!(read_value(&fc, "key-7").await.as_deref(), Some("value-7"));
                        assert_eq!(read_value(&fc, "a").await, None);
                    }
                    fc.close().await.unwrap();
                    result.err()
                };
                match failed {
                    Some(ShardError::Unavailable { context, .. }) => contexts.push(context),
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
            assert_eq!(fc.applied_offset().await, 1, "{failing:?}");
            let a = read_value(&fc, "a").await;
            assert_eq!(a.as_deref(), Some("1"), "{failing:?}");
        }

        env.install_snapshot(&fc, &chunks).await.unwrap();
        assert_eq!(read_value(&fc, "a").await, None);
        assert_eq!(read_value(&fc, "key-7").await.as_deref(), Some("value-7"));
        fc.close().await.unwrap();
    });
}

/// A crash of the machine at any operation of an install leaves the follower with the snapshot,
/// whole, or with all that it had, its log included: it tells the next election every entry that it
/// acknowledged, also those that its database doesn't have on disk. The leader can install its
/// snapshot again.
#[test]
fn test_follower_controller_install_snapshot_survives_a_crash() {
    // One past the log of the follower, and one before its end, whose leader has other entries
    // there
    for last in [99, 4] {
        crash_as_it_installs(last);
    }
}

/// Crashes a follower at each operation of the install of a snapshot of the entries up to `last`.
fn crash_as_it_installs(last: i64) {
    let base_dir = Path::new("");
    let chunks = run_on(DirFs::default(), base_dir, async |env| {
        env.snapshot_chunks_up_to(1, last).await
    });
    let mut installed = Vec::new();
    let mut acknowledged = false;
    for n in 1.. {
        let (fs, wal_dir) = (DirFs::default(), Rc::new(TempDir::new("crashed")));
        run_with_log(fs.clone(), base_dir, &wal_dir, async |env| {
            // It acknowledged the entries up to 5, applies those up to 3, and has those up to 1 on
            // disk without its log
            env.write_log(1, 0..6).await;
            env.write_db(1, 0..2).await;
            let state = ShardState::from(env.open_files().await);
            let (leader, requests, replies) = LocalClient::open(AHEAD);
            let stream = Stream { requests, replies };
            let (state, streaming) = state.replicate(1, None, stream).await;
            let state = state.unwrap();
            leader.send(advertisement(3).encode_to_vec()).await;
            env.eventually(async || state.replica().log().applied_offset() == 3)
                .await;
            leader.finish().await;
            streaming.unwrap().await.unwrap().unwrap();

            let ctx = CancellationToken::new();
            let (_caller, (requests, replies), _sender) = env.send_snapshot(&chunks);
            let stream = Stream { requests, replies };
            let install = ShardState::install_snapshot(state, INVALID_TERM, None, stream, &ctx);
            let installed = env.fs.stop_at(n, install).await;
            acknowledged = installed.is_some();
            env.fs.crash();
            if let Some((state, installed)) = installed {
                std::mem::forget(state);
                installed.unwrap();
            }
        });

        let new = run_with_log(fs, base_dir, &wal_dir, async |env| {
            let fc = env.open().await;
            assert_eq!((fc.role().await, fc.term().await), (Role::Fenced, 1), "{n}");
            let status = get_status(&fc).await.unwrap();
            let new = read_value(&fc, "key-3").await.is_some();
            let (a, commits) = (read_value(&fc, "a").await, status.commit_offset.to_string());
            let told = head(&new_term(&fc, 1).await.unwrap());
            if new {
                assert_eq!((status.head_offset, status.commit_offset), (last, last));
                assert_eq!((told, a), ((INVALID_TERM, last), None), "{n}");
            } else {
                assert!([1, 3].contains(&status.commit_offset), "{n}: {commits}");
                assert_eq!((status.head_offset, a), (5, Some(commits)), "{n}");
                assert_eq!(told, (1, 5), "{n}");
            }

            env.install_snapshot(&fc, &chunks).await.unwrap();
            assert_eq!(read_value(&fc, "key-3").await.as_deref(), Some("value-3"));
            assert_eq!(get_status(&fc).await.unwrap().head_offset, last);
            fc.close().await.unwrap();
            new
        });
        installed.push(new);
        if acknowledged {
            break;
        }
    }
    // All that it had until one of the operations, and the snapshot from it on
    assert!(installed.is_sorted(), "{installed:?}");
    assert_eq!((installed[0], installed.last()), (false, Some(&true)));
}

/// The log that a follower writes after a snapshot is its own: a crash leaves it the entries that
/// it acknowledged since.
#[test]
fn test_follower_keeps_the_log_that_it_wrote_after_a_snapshot() {
    simulate(async |env| {
        let fc = env.follower_with_records().await;
        let chunks = env.snapshot_chunks(1).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        let append = add_request(1, 100, &[("a", "100")], INVALID_OFFSET);
        stream.add_request(append).await;
        assert_eq!(stream.get_response().await, 100);

        let crashed = env.crash(fc);
        let fc = crashed.open().await;
        assert_eq!(head(&new_term(&fc, 2).await.unwrap()), (1, 100));
        fc.close().await.unwrap();
    });
}

/// The first call after a process that died as the snapshot took its place can want another key
/// sorting, which converts the snapshot as it opens: the former log goes all the same.
#[test]
fn test_follower_new_key_sorting_after_an_unfinished_install_drops_the_former_log() {
    simulate(async |env| {
        env.write_log(1, 0..6).await;
        env.write_db(1, 0..2).await;
        let chunks = env.snapshot_chunks_up_to(1, 4).await;
        let mut loader = env.databases.load_snapshot(NAMESPACE, SHARD).await.unwrap();
        for chunk in &chunks {
            let name = std::str::from_utf8(&chunk.name).unwrap();
            let added = loader.add_chunk(name, 0, 1, &chunk.content);
            added.await.unwrap();
        }
        loader.complete().await.unwrap();
        loader.close().await.unwrap();

        let fc = env.shard();
        let res = new_term_with(&fc, 2, &natural()).await.unwrap();
        assert_eq!((head(&res), res.commit_offset), ((INVALID_TERM, 4), 4));
        assert_eq!(read_value(&fc, "key-3").await.as_deref(), Some("value-3"));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_install_snapshot_fails_to_recover_database() {
    // A leader whose record of the term is damaged
    let chunks = run_on(SimFs::new(), Path::new(""), async |env| {
        let db = env.open_leader_db().await;
        put_raw(&db, b"__oxia/term", &[0xff, 0xff]).await;
        db.close().await.unwrap();
        env.leader_chunks(1).await
    });
    simulate(async move |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();

        let err = env.install_snapshot(&fc, &chunks).await.unwrap_err();
        assert!(
            matches!(&err, ShardError::Unavailable { context, .. } if context == "failed to initialize database"),
            "{err}"
        );
        // The next call that opens the shard tries again
        assert!(matches!(get_status(&fc).await, Err(ShardError::NotMember)));
        let err = new_term(&fc, 2).await.unwrap_err();
        assert!(matches!(err, ShardError::Db(_)), "{err}");
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_install_snapshot_fails_when_first_chunk_fails() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let (caller, requests, replies) = LocalClient::open(AHEAD);
        drop(caller);
        let err = install(&fc, None, requests, replies).await.unwrap_err();
        assert!(
            matches!(
                &err,
                ShardError::Unavailable { context, .. }
                    if context == "failed to read first snapshot chunk"
            ),
            "{err}"
        );
        assert_eq!(fc.role().await, Role::Fenced);
        fc.close().await.unwrap();
    });
}
