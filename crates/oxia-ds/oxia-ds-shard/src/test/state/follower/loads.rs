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

//! The tests of a snapshot that loads beside the shard, while that goes on, and of what it finds as it takes
//! its place. Not in the Go tests: there, the first chunk takes the place of the log and the database.

use std::path::Path;
use std::pin::pin;
use std::time::Duration;

use buffa::Message;
use oxia_async::promise;
use oxia_ds_db::kvstore::tests::DirFs;
use oxia_ds_db::tests::{poll_now, put, puts, record_term, write_entry};
use oxia_ds_db::{Database, INVALID_OFFSET, INVALID_TERM, TermConfig};
use oxia_proto::replication::{SnapshotChunk, SnapshotResponse};
use oxia_rt::{JoinHandle, spawn};
use oxia_stream::LocalClient;
use roble::Fs;

use super::fixtures::*;
use crate::error::ShardError;
use crate::log::tests::entry_at;
use crate::{
    Leadership, Role, ShardControl, ShardDirector, ShardLifecycle, ShardReplication, ShardRole,
};

/// A snapshot under way, whose leader has sent its first chunk, and has the others.
struct Loading {
    leader: LocalClient,
    others: Vec<SnapshotChunk>,
    installing: JoinHandle<Result<(), ShardError>>,
}

impl Loading {
    /// The install number `n` of the server, of the snapshot `chunks` of the leader of `term`.
    async fn start(env: &Env, fc: &Fc<DirFs>, n: u32, term: i64, chunks: &[SnapshotChunk]) -> Self {
        let (leader, requests, replies) = LocalClient::open(AHEAD);
        let installing = spawn({
            let fc = fc.clone();
            async move { fc.install_snapshot(term, None, requests, replies).await }
        });
        let (first, others) = chunks.split_first().unwrap();
        leader.send(first.encode_to_vec()).await;
        env.eventually(async || has_files(env, n).await).await;
        Loading {
            leader,
            others: others.to_vec(),
            installing,
        }
    }

    /// The leader sends the others, and the shard answers.
    async fn finish(self) -> Result<(), ShardError> {
        for chunk in self.others {
            self.leader.send(chunk.encode_to_vec()).await;
        }
        self.leader.finish().await;
        self.installing.await.unwrap()
    }
}

/// Whether the install number `n` of the server has files on disk, beside the database.
async fn has_files(env: &Env, n: u32) -> bool {
    let staged = format!("data/snapshots/shard-{SHARD}/install-{n}");
    let files = env.fs.list(Path::new(&staged)).await;
    files.is_ok_and(|files| !files.is_empty())
}

/// The snapshot of the leader of `term`, once it has applied the entries of `offsets` too.
async fn chunks_after(env: &Env, term: i64, offsets: std::ops::Range<i64>) -> Vec<SnapshotChunk> {
    let mut db = env.open_leader_db().await;
    for offset in offsets {
        let key = format!("key-{offset}");
        let entry = write_entry(offset, puts(vec![put(key, format!("value-{offset}"))]));
        apply(&mut db, &entry).await;
    }
    let config = TermConfig::default();
    let recorded = record_term(&mut db, term, &config, 0);
    recorded.await.unwrap();
    db.close().await.unwrap();
    env.leader_chunks(term).await
}

fn assert_outdated(installed: Result<(), ShardError>, at: i64) {
    let err = installed.unwrap_err();
    assert!(
        matches!(err, ShardError::SnapshotOutdated { offset } if offset == at),
        "{err}"
    );
}

/// The member has all of the snapshot, whose last entry is at `offset`, from this leader: it says so, and keeps
/// what it has.
async fn assert_held(env: &Env, fc: &Fc<DirFs>, term: i64, chunks: &[SnapshotChunk], offset: i64) {
    let (leader, requests, replies) = LocalClient::open(AHEAD);
    for chunk in chunks {
        leader.send(chunk.encode_to_vec()).await;
    }
    leader.finish().await;
    let before = get_status(fc).await.unwrap();
    let db = fc.db().await.unwrap().downgrade();
    fc.install_snapshot(term, None, requests, replies)
        .await
        .unwrap();
    let answer = SnapshotResponse::decode_from_slice(&leader.next().await.unwrap()).unwrap();
    assert_eq!(answer.ack_offset, offset);
    assert_eq!(get_status(fc).await.unwrap(), before);
    assert!(db.upgrade().is_some(), "it replaced the database");
    assert!(!has_files(env, 1).await);
}

/// The leader gave up on a snapshot, and sent the next one, which holds more. The first one is of the same term,
/// and would take the member back: the leader counts on what the member told it since.
#[compio::test]
async fn a_snapshot_that_is_late_does_not_replace_the_next_one() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let first = chunks_after(&env, 1, 0..5).await;
        let next = chunks_after(&env, 1, 5..8).await;
        let late = Loading::start(&env, &fc, 1, 1, &first).await;
        env.install_snapshot(&fc, &next).await.unwrap();

        late.finish().await.unwrap();
        assert!(!has_files(&env, 1).await);
        assert_eq!(
            (fc.settled_role().await, fc.applied_offset().await),
            (Role::Follower, 7)
        );
        assert_eq!(read_value(&fc, "key-7").await.as_deref(), Some("value-7"));
        fc.close().await;
    })
    .await;
}

/// The same with entries after the next snapshot, which the member acknowledged, and hasn't applied: the leader
/// may have committed them with its ack.
#[compio::test]
async fn a_snapshot_that_is_late_does_not_drop_entries_of_its_term() {
    for with_next in [true, false] {
        simulate(async move |env| {
            let fc = env.open().await;
            new_term(&fc, 1).await.unwrap();
            let chunks = chunks_after(&env, 1, 0..5).await;
            if !with_next {
                // Its log has the entries up to there: the snapshot was for nothing
                env.append_uncommitted_entries(&fc, 5).await;
            }
            let late = Loading::start(&env, &fc, 1, 1, &chunks).await;
            if with_next {
                env.install_snapshot(&fc, &chunks).await.unwrap();
            }
            let stream = env.append_entries(&fc, 1);
            for offset in 5..8 {
                let append = add_request(1, offset, &[("a", "v")], INVALID_OFFSET);
                stream.add_request(append).await;
                assert_eq!(stream.get_response().await, offset);
            }
            stream.end().await.unwrap();

            late.finish().await.unwrap();
            let status = get_status(&fc).await.unwrap();
            assert_eq!((status.role, status.head_offset), (Role::Follower, 7));
            fc.close().await;
        })
        .await;
    }
}

/// A leader goes on while a snapshot of its own term loads, and doesn't give way to it, even if it has no entry of
/// its term yet: the term has no other leader.
#[compio::test]
async fn a_leader_is_not_replaced_by_a_snapshot_of_its_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let leadership = Leadership {
            term: 1,
            replication_factor: 1,
            ..Leadership::default()
        };
        fc.lead(leadership).await.unwrap();
        let chunks = chunks_after(&env, 1, 0..5).await;
        let loading = Loading::start(&env, &fc, 1, 1, &chunks).await;
        assert_outdated(loading.finish().await, 4);
        assert_eq!(fc.settled_role().await, Role::Leader);
        fc.close().await;
    })
    .await;
}

/// The entries after the snapshot can be of an earlier term: a new leader sends those that aren't committed
/// too, and the member acknowledges them. They stay whatever came between the snapshot and them, also if the
/// member is fenced again in the term.
#[compio::test]
async fn a_snapshot_that_is_late_does_not_drop_entries_of_an_earlier_term() {
    for since in [
        "snapshot, stream",
        "stream",
        "truncation",
        "stream, new term",
    ] {
        simulate(async |env| {
            let fc = env.replicating_follower().await;
            let uncommitted = if since == "truncation" { 9 } else { 5 };
            if since != "snapshot, stream" {
                env.append_uncommitted_entries(&fc, uncommitted).await;
            }
            new_term(&fc, 2).await.unwrap();
            let chunks = chunks_after(&env, 2, 0..5).await;
            let late = Loading::start(&env, &fc, 1, 2, &chunks).await;
            if since == "snapshot, stream" {
                env.install_snapshot(&fc, &chunks).await.unwrap();
            }
            if since == "truncation" {
                assert_eq!(fc.truncate_after(2, 7).await.unwrap(), 7);
            } else {
                let stream = env.append_entries(&fc, 2);
                for offset in 5..8 {
                    let mut append = add_request(2, offset, &[("a", "v")], INVALID_OFFSET);
                    append.entry.get_or_insert_default().term = 1;
                    stream.add_request(append).await;
                    assert_eq!(stream.get_response().await, offset, "{since}");
                }
                stream.end().await.unwrap();
            }
            if since == "stream, new term" {
                assert_eq!(head(&new_term(&fc, 2).await.unwrap()), (1, 7));
            }

            late.finish().await.unwrap();
            assert_eq!(get_status(&fc).await.unwrap().head_offset, 7, "{since}");
            fc.close().await;
        })
        .await;
    }
}

/// So do they if the call of the snapshot itself is late, and comes once the member follows, or once it is fenced
/// again in the term, whose leader it told that it has them.
#[compio::test]
async fn a_snapshot_that_comes_late_does_not_drop_entries_of_an_earlier_term() {
    for fences in 0..3 {
        simulate(async |env| {
            let fc = env.replicating_follower().await;
            env.append_uncommitted_entries(&fc, 9).await;
            new_term(&fc, 2).await.unwrap();
            assert_eq!(fc.truncate_after(2, 7).await.unwrap(), 7);
            for _ in 0..fences {
                new_term(&fc, 2).await.unwrap();
            }
            let chunks = chunks_after(&env, 2, 0..5).await;
            assert_held(&env, &fc, 2, &chunks, 4).await;
            assert_eq!(get_status(&fc).await.unwrap().head_offset, 7, "{fences}");
            fc.close().await;
        })
        .await;
    }
}

/// A leader that lost the acks of its member sends it a snapshot that this one has already. It then goes on from
/// there, and gets the acks of what the member holds past it, though it had applied no more: a majority can need
/// them.
#[compio::test]
async fn a_leader_that_lost_the_acks_goes_on_from_its_snapshot() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        env.append_uncommitted_entries(&fc, 8).await;
        let chunks = chunks_after(&env, 1, 0..5).await;
        assert_held(&env, &fc, 1, &chunks, 4).await;

        let stream = env.append_entries(&fc, 1);
        for offset in 5..8 {
            let append = add_request(1, offset, &[("a", "v")], INVALID_OFFSET);
            stream.add_request(append).await;
            assert_eq!(stream.get_response().await, offset);
        }
        stream.end().await.unwrap();
        fc.close().await;
    })
    .await;
}

/// A new leader that doesn't know that the last entry is committed sends a snapshot without it to a member that has
/// it from a snapshot of the leader before. It then sends the entry, and needs the ack: a majority can need it.
#[compio::test]
async fn a_leader_that_knows_less_to_be_committed_goes_on_from_its_snapshot() {
    for opens_again in [false, true] {
        simulate(async |env| {
            let mut fc = env.open().await;
            new_term(&fc, 1).await.unwrap();
            // The leader of the next term sends it. Its files are of this one, as those of `more` come after them
            let mut less = chunks_after(&env, 1, 0..4).await;
            for chunk in &mut less {
                chunk.term = 2;
            }
            let more = chunks_after(&env, 1, 4..5).await;
            env.install_snapshot(&fc, &more).await.unwrap();
            if opens_again {
                fc.close().await;
                fc = env.open().await;
            }
            assert_eq!(head(&new_term(&fc, 2).await.unwrap()), (INVALID_TERM, 4));
            assert_held(&env, &fc, 2, &less, 3).await;
            assert_eq!(fc.applied_offset().await, 4);

            let stream = env.append_entries(&fc, 2);
            for (offset, previous_crc) in [(4, 1233), (5, 1234)] {
                let mut append = add_request(2, offset, &[("a", "v")], 3);
                append.entry.get_or_insert_default().term = 1;
                append.previous_entry_crc = Some(previous_crc);
                stream.add_request(append).await;
                assert_eq!(stream.get_response().await, offset);
            }
            stream
                .add_request(add_request(2, 6, &[("a", "6")], 6))
                .await;
            assert_eq!(stream.get_response().await, 6);
            env.eventually(async || fc.applied_offset().await == 6)
                .await;
            let log = fc.wal().await;
            let first = entry_at(&log, 5).await;
            assert_eq!(first.meta().previous_checksum, Some(1234));
            let next = entry_at(&log, 6).await;
            assert_eq!(next.meta().previous_checksum, first.meta().checksum);
            assert_eq!(read_value(&fc, "key-4").await.as_deref(), Some("value-4"));
            assert_eq!(read_value(&fc, "a").await.as_deref(), Some("6"));
            stream.end().await.unwrap();
            fc.close().await;
        })
        .await;
    }
}

/// A member that has entries of an earlier leader after what it applied refuses a snapshot that holds less than
/// that: the leader may not have them.
#[compio::test]
async fn a_snapshot_is_refused_with_entries_of_an_earlier_term_after_the_applied_ones() {
    simulate(async |env| {
        env.write_log(1, 0..8).await;
        env.write_db(1, 0..5).await;
        let fc = env.open().await;
        assert_eq!(head(&new_term(&fc, 2).await.unwrap()), (1, 7));
        let chunks = chunks_after(&env, 2, 0..3).await;
        assert_outdated(env.install_snapshot(&fc, &chunks).await, 2);
        let status = get_status(&fc).await.unwrap();
        assert_eq!((status.head_offset, status.commit_offset), (7, 4));
        fc.close().await;
    })
    .await;
}

/// A member without a term takes any snapshot, also with more in its database, which no member has: it would
/// refuse the stream of the leader until it has a term.
#[compio::test]
async fn a_member_without_a_term_takes_a_snapshot_that_holds_less() {
    simulate(async |env| {
        let mut db = env.open_db().await;
        for offset in 0..5 {
            apply(&mut db, &entry(1, offset)).await;
        }
        db.close().await.unwrap();
        let fc = env.open().await;
        assert_eq!((fc.role(), fc.applied_offset().await), (Role::NotMember, 4));
        let chunks = chunks_after(&env, 1, 0..3).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        assert_eq!(
            (fc.settled_role().await, fc.term().await),
            (Role::Follower, 1)
        );
        assert_eq!(fc.applied_offset().await, 2);
        fc.close().await;
    })
    .await;
}

/// While a stream of the leader is open, no snapshot takes its place, whatever it holds.
#[compio::test]
async fn a_snapshot_does_not_take_its_place_under_a_stream() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let chunks = chunks_after(&env, 1, 0..5).await;
        let late = Loading::start(&env, &fc, 1, 1, &chunks).await;
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);

        let err = late.finish().await.unwrap_err();
        assert!(matches!(err, ShardError::StreamAlreadyOpen), "{err}");
        stream.end().await.unwrap();
        fc.close().await;
    })
    .await;
}

/// Entries of an earlier term past the snapshot go: the leader of the term doesn't have them.
#[compio::test]
async fn a_snapshot_replaces_entries_of_an_earlier_term() {
    simulate(async |env| {
        let fc = env.replicating_follower().await;
        env.append_uncommitted_entries(&fc, 9).await;
        new_term(&fc, 2).await.unwrap();
        let chunks = chunks_after(&env, 2, 0..5).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        assert_eq!(get_status(&fc).await.unwrap().head_offset, 4);
        fc.close().await;
    })
    .await;
}

/// A snapshot has files as it comes, before its first chunk. They go with the stream of a leader that sends none.
#[compio::test]
async fn the_files_of_a_snapshot_without_a_chunk_go_with_its_stream() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        for (n, is_gone) in [(1, false), (2, true)] {
            let (leader, requests, replies) = LocalClient::open(AHEAD);
            let installing = spawn({
                let fc = fc.clone();
                async move { fc.install_snapshot(1, None, requests, replies).await }
            });
            env.eventually(async || has_files(&env, n).await).await;
            if is_gone {
                drop(leader);
                let err = installing.await.unwrap().unwrap_err();
                assert!(matches!(err, ShardError::ChangeFailed { .. }), "{err}");
            } else {
                leader.finish().await;
                installing.await.unwrap().unwrap();
                assert!(leader.next().await.is_none(), "it has no answer");
            }
            assert!(!has_files(&env, n).await);
        }
        assert_eq!(
            (fc.settled_role().await, fc.term().await),
            (Role::Fenced, 1)
        );
        fc.close().await;
    })
    .await;
}

/// A new term doesn't wait for a snapshot of the term before, nor does a stream, which a leader whose log still
/// has every entry tries. The snapshot is refused once it is whole, and its files go.
#[compio::test]
async fn a_later_term_refuses_a_snapshot_that_loads() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let chunks = chunks_after(&env, 1, 0..5).await;
        let loading = Loading::start(&env, &fc, 1, 1, &chunks).await;
        let fenced = oxia_rt::timeout(Duration::from_secs(10), new_term(&fc, 2)).await;
        let fenced = fenced.expect("it waits for the snapshot").unwrap();
        assert_eq!(head(&fenced), (INVALID_TERM, INVALID_OFFSET));

        let err = loading.finish().await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::TermInvalid {
                    term: 1,
                    current: 2
                }
            ),
            "{err}"
        );
        assert!(!has_files(&env, 1).await);
        assert_eq!(
            (fc.settled_role().await, fc.term().await),
            (Role::Fenced, 2)
        );
        fc.close().await;
    })
    .await;
}

/// A member without a term takes the snapshot of any leader. One that got an earlier term meanwhile, from a
/// coordinator that is late, doesn't.
#[compio::test]
async fn a_member_without_a_term_that_gets_another_one_refuses_the_snapshot() {
    simulate(async |env| {
        let fc = env.open().await;
        let chunks = chunks_after(&env, 5, 0..5).await;
        let loading = Loading::start(&env, &fc, 1, 5, &chunks).await;
        assert_eq!(new_term(&fc, 3).await.unwrap().term, 3);
        let err = loading.finish().await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::TermInvalid {
                    term: 5,
                    current: 3
                }
            ),
            "{err}"
        );
        fc.close().await;
    })
    .await;
}

/// A deletion ends the snapshots that load, and waits until their files are gone: the next shard of this id has
/// its files there.
#[compio::test]
async fn a_deletion_waits_until_the_files_of_the_snapshots_are_gone() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let chunks = chunks_after(&env, 1, 0..5).await;
        let first = Loading::start(&env, &fc, 1, 1, &chunks).await;
        let second = Loading::start(&env, &fc, 2, 1, &chunks).await;
        // As a load whose disk takes its time to remove the files
        let (removed, removing) = promise();
        fc.inner.tasks.spawn(async move { removing.await.unwrap() });
        let mut deleting = pin!(fc.delete(1));
        let deleted = oxia_rt::timeout(Duration::from_millis(100), deleting.as_mut()).await;
        deleted.expect_err("it doesn't wait for the loads");
        assert_eq!(fc.role(), Role::NotMember);
        removed.resolve(());
        let deleted = oxia_rt::timeout(Duration::from_secs(10), deleting).await;
        deleted.expect("it waits for the leader").unwrap();
        for (loading, n) in [(first, 1), (second, 2)] {
            assert!(!has_files(&env, n).await);
            let err = loading.installing.await.unwrap().unwrap_err();
            assert!(matches!(err, ShardError::ChangeFailed { .. }), "{err}");
        }
        assert_eq!(env.open().await.term().await, INVALID_TERM);
    })
    .await;
}

/// A deletion that comes as a snapshot takes its place waits for that, and deletes what the shard has then.
#[compio::test]
async fn a_deletion_that_comes_as_a_snapshot_takes_its_place_deletes_it() {
    simulate(async |env| {
        let fc = env.replicating_follower().await;
        env.append_uncommitted_entries(&fc, 2).await;
        let chunks = chunks_after(&env, 1, 0..5).await;
        // The database waits for it as it closes
        let using = fc.db().await.unwrap();
        let loading = Loading::start(&env, &fc, 1, 1, &chunks).await;
        let mut finishing = pin!(loading.finish());
        let taking = oxia_rt::timeout(Duration::from_millis(100), finishing.as_mut()).await;
        taking.expect_err("it doesn't wait for the reader");
        let mut deleting = pin!(fc.delete(1));
        assert!(poll_now(deleting.as_mut()).is_pending());
        drop(using);
        let both = async { tokio::join!(deleting, finishing) };
        let both = oxia_rt::timeout(Duration::from_secs(10), both).await;
        let (deleted, _) = both.expect("they wait for each other");
        deleted.unwrap();
        assert!(!has_files(&env, 1).await);
        assert_eq!(env.open().await.term().await, INVALID_TERM);
    })
    .await;
}

/// A deletion that fails leaves the snapshots that load to go on. The shard removes their files as it opens again,
/// so that such a one is refused once it is whole, and takes the next one.
#[compio::test]
async fn a_snapshot_that_loads_as_a_deletion_fails_is_refused() {
    use std::os::unix::fs::PermissionsExt;

    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let chunks = chunks_after(&env, 1, 0..5).await;
        let loading = Loading::start(&env, &fc, 1, 1, &chunks).await;
        let shards = env.wal_dir.0.join(NAMESPACE);
        let set_mode = |mode| {
            let permissions = std::fs::Permissions::from_mode(mode);
            std::fs::set_permissions(&shards, permissions).unwrap();
        };
        set_mode(0o555);
        fc.delete(1).await.unwrap_err();
        set_mode(0o755);
        assert!(!loading.installing.is_finished(), "the deletion ended it");
        // This disk lists no directory, so the open doesn't find them
        let staged = format!("data/snapshots/shard-{SHARD}/install-1");
        for file in env.fs.list(Path::new(&staged)).await.unwrap() {
            env.fs
                .remove(&Path::new(&staged).join(file.name))
                .await
                .unwrap();
        }
        new_term(&fc, 1).await.unwrap();

        let err = loading.finish().await.unwrap_err();
        assert!(
            err.to_string().starts_with("failed to complete snapshot"),
            "{err}"
        );
        env.install_snapshot(&fc, &chunks).await.unwrap();
        assert_eq!(fc.applied_offset().await, 4);
        fc.close().await;
    })
    .await;
}

/// The close waits for a snapshot that takes its place, and closes the files that the shard has then: they open
/// again.
#[compio::test]
async fn a_shard_that_closes_as_a_snapshot_takes_its_place_closes_its_files() {
    simulate(async |env| {
        let fc = env.replicating_follower().await;
        env.append_uncommitted_entries(&fc, 2).await;
        let chunks = chunks_after(&env, 1, 0..5).await;
        // The database waits for it as it closes
        let using = fc.db().await.unwrap();
        let loading = Loading::start(&env, &fc, 1, 1, &chunks).await;
        let mut finishing = pin!(loading.finish());
        let taking = oxia_rt::timeout(Duration::from_millis(100), finishing.as_mut()).await;
        taking.expect_err("it doesn't wait for the reader");
        let mut closing = pin!(fc.close());
        assert!(poll_now(closing.as_mut()).is_pending());
        drop(using);
        tokio::join!(closing, finishing).1.ok();

        let fc = env.open().await;
        assert_eq!((fc.term().await, fc.applied_offset().await), (1, 4));
        assert_eq!(read_value(&fc, "key-3").await.as_deref(), Some("value-3"));
        fc.close().await;
    })
    .await;
}

/// A close that is dropped while a snapshot takes its place goes on in the tasks of the director, and the next one
/// waits for it.
#[compio::test]
async fn a_close_of_the_director_that_was_dropped_as_a_snapshot_takes_its_place_closes_the_files() {
    simulate(async |env| {
        env.replicating_follower().await.close().await;
        let director = env.director();
        let fc = director.get_or_create(SHARD, NAMESPACE).unwrap();
        env.append_uncommitted_entries(&fc, 2).await;
        let chunks = chunks_after(&env, 1, 0..5).await;
        // The database waits for it as it closes
        let using = fc.db().await.unwrap();
        let loading = Loading::start(&env, &fc, 1, 1, &chunks).await;
        let mut finishing = pin!(loading.finish());
        let taking = oxia_rt::timeout(Duration::from_millis(100), finishing.as_mut()).await;
        taking.expect_err("it doesn't wait for the reader");
        {
            let mut closing = pin!(director.close());
            for _ in 0..5 {
                assert!(poll_now(closing.as_mut()).is_pending());
                oxia_rt::sleep(Duration::from_millis(5)).await;
            }
        }
        let mut closing = pin!(director.close());
        for _ in 0..5 {
            assert!(poll_now(closing.as_mut()).is_pending(), "it returns early");
            oxia_rt::sleep(Duration::from_millis(5)).await;
        }
        drop(using);
        tokio::join!(closing, finishing).1.ok();
        assert!(!fc.inner.state.borrow().is_open(), "its files are open");
    })
    .await;
}

/// A member that got the range of a split child since doesn't take a snapshot that has all of the parent.
#[compio::test]
async fn a_snapshot_without_the_range_of_the_child_is_refused() {
    simulate(async |env| {
        let fc = env.replicating_follower().await;
        let chunks = chunks_after(&env, 1, 0..5).await;
        let loading = Loading::start(&env, &fc, 1, 1, &chunks).await;
        let stream = env.append_entries_of(&fc, 1, split_test_range());
        stream.end().await.unwrap();
        assert_outdated(loading.finish().await, 4);
        fc.close().await;
    })
    .await;
}
