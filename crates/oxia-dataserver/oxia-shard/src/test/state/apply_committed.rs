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

//! The tests of the worker, and of its trims between two entries. Those of the leader and of the
//! follower have what it does with the entries.

use std::path::Path;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use buffa::{DecodeError, Message};
use oxia_async::promise;
use oxia_db::tests::{
    CapturedLogs, Stores, batch_key, control_entry, poll_now, put, put_raw, puts, write_entry,
};
use oxia_db::{DbError, Factory, FactoryConfig, INVALID_OFFSET};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{NotificationBatch, NotificationEntry, PutRequest};
use oxia_proto::proto::{ControlRequest, RecordChecksumRequest};
use oxia_proto::replication::LogEntry;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use roble::sim::SimFs;

use super::*;
use crate::log::Log;
use crate::log::tests::{NAMESPACE, SEGMENT_SIZE, append_all, log_config_with, run};
use crate::replication::tests::FakeReplicationProvider;
use crate::state::{CommitOffset, now_millis};
use crate::tests::files::{Files, close_files, open_in, open_on};

/// How long the databases keep their notifications: they are trimmed as often as they can be, every
/// 500 ms.
const RETENTION: Duration = Duration::from_millis(10);

/// The files of the shard 0 in term 1, which records notifications.
async fn open(dir: &Path) -> Files {
    let config = FactoryConfig {
        data_dir: "data".into(),
        cache_size_mb: 1,
        notifications_retention: RETENTION,
        ..FactoryConfig::default()
    };
    let databases = Rc::new(Factory::new(SimFs::new(), config));
    let log_config = log_config_with(dir, SEGMENT_SIZE);
    open_on(databases, log_config, Rc::default(), 0).await
}

/// A worker that applies what is committed of `log` to `db`.
fn started(
    shard: &Shard<SimFs, FakeReplicationProvider>,
    log: &Log,
    commit: &CommitOffset,
    db: Db<SimFs>,
) -> ApplyWorker<SimFs> {
    let applying = Applying::new(shard, 1, log.reader(), commit.committed());
    ApplyWorker::new(CancellationToken::new(), applying, db)
}

/// The entry at `offset` that puts a key at the time `timestamp`.
fn entry(offset: i64, timestamp: u64) -> LogEntry {
    LogEntry {
        timestamp,
        ..write_entry(offset, puts(vec![put(format!("key-{offset}"), "v")]))
    }
}

/// Has `log` hold `entries`, from the offset 0 on, which are committed.
async fn commit_all(log: &Log, commit: &mut CommitOffset, entries: Vec<LogEntry>) {
    let last = entries.len() as i64 - 1;
    append_all(log.wal(), entries).await;
    commit.commit(last);
}

/// Waits until `condition` holds.
async fn eventually(mut condition: impl FnMut() -> bool) {
    for _ in 0..1000 {
        if condition() {
            return;
        }
        oxia_rt::sleep(Duration::from_millis(10)).await;
    }
    panic!("the condition never held");
}

/// The files stay open from one state to the next. The next worker goes on after the last entry
/// applied, and between the two nothing applies what is committed.
#[compio::test]
async fn a_worker_goes_on_after_the_one_before() {
    run("restarted", async |dir| {
        let (shard, (log, db, mut commit)) = open_in(&dir, 0).await;
        append_all(log.wal(), (0..4).map(|offset| entry(offset, 0))).await;
        let worker = started(&shard, &log, &commit, db);
        commit.commit(1);
        eventually(|| worker.reader.applied_offset() == 1).await;
        let db = worker.stop().await;

        commit.commit(3);
        oxia_rt::sleep(Duration::from_millis(50)).await;
        assert_eq!(db.reader().applied_offset(), 1);

        let worker = started(&shard, &log, &commit, db);
        eventually(|| worker.reader.applied_offset() == 3).await;
        let db = worker.stop().await;
        assert_eq!(log.reader().applied_offset(), 3);
        close_files(log, db).await.unwrap();
    })
    .await;
}

/// The worker has handles of its own on the database, which go with it as it stops: its close waits
/// for no one then.
#[compio::test]
async fn a_worker_that_stopped_has_no_handle_on_the_database() {
    run("handles", async |dir| {
        let (shard, (log, mut db, commit)) = open_in(&dir, 0).await;
        for _ in 0..2 {
            let worker = started(&shard, &log, &commit, db);
            let handles = format!("{:?}", worker.reader);
            assert_eq!(handles, "DbReader { handles: 2, .. }");
            db = worker.stop().await;
            let handles = format!("{:?}", db.reader());
            assert_eq!(handles, "DbReader { handles: 1, .. }");
        }
        close_files(log, db).await.unwrap();
    })
    .await;
}

/// The task trims the notifications every tenth of the retention, within 500 ms: those past the
/// retention go, and the later ones stay.
#[compio::test]
async fn test_notifications_trimmer_trims_every_tenth_of_the_retention() {
    for cached in [false, true] {
        run("trims", async move |dir| {
            let (shard, (log, db, mut commit)) = open(&dir).await;
            // From the first reader on, the database caches the batches
            let _reader = cached.then(|| db.reader().notifications(INVALID_OFFSET));
            // The first fifty are of an hour ago, the others of an hour later
            let now = now_millis();
            let entries = (0..100).map(|offset| {
                let hour = 3_600_000;
                entry(offset, if offset < 50 { now - hour } else { now + hour })
            });
            commit_all(&log, &mut commit, entries.collect()).await;
            let worker = started(&shard, &log, &commit, db);
            eventually(|| worker.reader.trimmed_notifications_offset() == 49).await;

            let mut kept = worker.reader.notifications(49);
            let kept = kept.next().await.unwrap();
            let offsets: Vec<_> = kept.iter().map(|(offset, _)| offset).collect();
            assert_eq!(offsets, Vec::from_iter(50..100), "cached: {cached}");
            close_files(log, worker.stop().await).await.unwrap();
        })
        .await;
    }
}

/// A trim that fails is logged, and the next one runs all the same.
#[compio::test]
async fn test_notifications_trimmer_run_keeps_trimming_after_failure() {
    let logs = CapturedLogs::new(tracing::Level::WARN);
    let failed = "Failed to trim notifications";
    run("failed-trims", async |dir| {
        let (shard, (log, db, commit)) = open(&dir).await;
        let worker = started(&shard, &log, &commit, db);
        put_raw(&worker.reader, &batch_key(0), &[0xff]).await;
        put_raw(&worker.reader, &batch_key(1), &batch(1)).await;
        eventually(|| logs.lines(failed).len() >= 2).await;
        let trimmed = worker.reader.trimmed_notifications_offset();
        assert_eq!(trimmed, INVALID_OFFSET);

        // The next one trims the batch, once it decodes
        put_raw(&worker.reader, &batch_key(0), &batch(0)).await;
        eventually(|| worker.reader.trimmed_notifications_offset() == 1).await;
        close_files(log, worker.stop().await).await.unwrap();
    })
    .await;
    let error = DbError::CorruptedRecord {
        key: batch_key(0),
        source: DecodeError::UnexpectedEof,
    };
    let expected = format!(
        "WARN oxia_shard::state::apply_committed: {failed} namespace=\"{NAMESPACE}\" shard=0 \
         error={error}"
    );
    let lines = logs.lines(failed);
    assert!(lines.iter().all(|line| *line == expected), "{lines:#?}");
}

/// The database says when the next trim is due, across the states that have it. One that is due goes
/// ahead of the entries that wait, however many they are. Here it fails, so that the log tells when
/// it ran.
#[compio::test]
async fn test_notifications_trimmer_goes_ahead_of_the_entries() {
    let logs = CapturedLogs::new(tracing::Level::DEBUG);
    run("due", async |dir| {
        let (shard, (log, db, mut commit)) = open(&dir).await;
        put_raw(db.reader(), &batch_key(0), &[0xff]).await;
        commit_all(
            &log,
            &mut commit,
            (0..100).map(|offset| entry(offset, 0)).collect(),
        )
        .await;
        oxia_rt::sleep(Duration::from_millis(500)).await;

        let worker = started(&shard, &log, &commit, db);
        eventually(|| worker.reader.applied_offset() == 99).await;
        close_files(log, worker.stop().await).await.unwrap();
    })
    .await;
    let lines = logs.lines(" oxia_shard::state::apply_committed: ");
    assert!(
        lines[0].contains("Failed to trim notifications"),
        "{lines:#?}"
    );
    let applied = lines.iter().filter(|line| line.contains("Applying"));
    assert_eq!(applied.count(), 100);
}

/// An entry that keeps failing to apply holds back those after it, and not the trims.
#[compio::test]
async fn test_notifications_trimmer_goes_on_while_an_entry_fails() {
    run("failed-entry", async |dir| {
        let damaged = LogEntry {
            value: vec![0xff],
            ..entry(1, 0)
        };
        let (shard, (log, db, mut commit)) = open(&dir).await;
        commit_all(&log, &mut commit, vec![entry(0, 0), damaged, entry(2, 0)]).await;
        let worker = started(&shard, &log, &commit, db);
        eventually(|| worker.reader.trimmed_notifications_offset() == 0).await;
        assert_eq!(worker.reader.applied_offset(), 0);
        close_files(log, worker.stop().await).await.unwrap();
    })
    .await;
}

/// A trim runs to its end, though the state ends meanwhile: the task then gives the database back.
/// Not in the Go tests.
#[compio::test]
async fn test_notifications_trimmer_close_waits_for_the_pass() {
    run("unfinished-trim", async |dir| {
        // The commits of a store that has a log of its own wait on the disk
        let stores = Stores::new(true);
        let db = stores.open_keeping(RETENTION).await;
        put_raw(db.reader(), &batch_key(0), &batch(0)).await;
        let reader = db.reader().clone();

        let (shard, (log, shard_db, commit)) = open(&dir).await;
        let ctx = CancellationToken::new();
        let mut task = pin!(
            Applying::new(&shard, 1, log.reader(), commit.committed())
                .apply_committed(ctx.clone(), db)
        );
        // The one of the trim writes its batch, and waits before it syncs it
        let ops = stores.fs.ops();
        stores.fs.pause_at(2);
        eventually(|| {
            assert!(poll_now(task.as_mut()).is_pending());
            stores.fs.ops() > ops
        })
        .await;
        assert_eq!(reader.trimmed_notifications_offset(), INVALID_OFFSET);

        ctx.cancel();
        let db = task.await;
        assert_eq!(reader.trimmed_notifications_offset(), 0);
        drop(reader);
        db.close().await.unwrap();
        close_files(log, shard_db).await.unwrap();
    })
    .await;
}

/// An entry allocates as many bytes in the task as the same one that is applied alone (D39).
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn an_entry_allocates_nothing_in_the_task() {
    run("allocations", async |dir| {
        let allocated = async |in_task: bool| {
            let stores = Stores::new(false);
            let mut db = stores.open(Encoder::Natural).await;
            let (shard, (log, shard_db, mut commit)) = open(&dir.join(in_task.to_string())).await;
            let entries = (0..20).map(|offset| entry(offset, 0));
            append_all(log.wal(), entries).await;
            let mut applying = Applying::new(&shard, 1, log.reader(), commit.committed());
            // The first ones grow the buffers
            commit.commit(9);
            let allocated = if in_task {
                let ctx = CancellationToken::new();
                let mut task = pin!(applying.apply_committed(ctx.clone(), db));
                assert!(poll_now(task.as_mut()).is_pending());
                assert_eq!(log.reader().applied_offset(), 9);
                commit.commit(19);
                let (allocated, applied) = allocated_bytes(|| poll_now(task.as_mut()));
                assert!(applied.is_pending());
                ctx.cancel();
                db = task.await;
                allocated
            } else {
                let applied = poll_now(applying.apply_up_to(&mut db, 9));
                assert!(matches!(applied, Poll::Ready(Ok(()))));
                commit.commit(19);
                let (allocated, applied) =
                    allocated_bytes(|| poll_now(applying.apply_up_to(&mut db, 19)));
                assert!(matches!(applied, Poll::Ready(Ok(()))));
                drop(applying);
                allocated
            };
            assert_eq!(log.reader().applied_offset(), 19);
            db.close().await.unwrap();
            close_files(log, shard_db).await.unwrap();
            allocated
        };
        assert_eq!(allocated(true).await, allocated(false).await);
    })
    .await;
}

/// The bytes of the batch of the entry at `offset`, of the time 0.
fn batch(offset: i64) -> Vec<u8> {
    let notification = NotificationEntry {
        key: Some(b"a".to_vec()),
        ..NotificationEntry::default()
    };
    NotificationBatch {
        offset,
        notifications: vec![notification],
        ..NotificationBatch::default()
    }
    .encode_to_vec()
}

/// The writes of a leader are answered as their entries are applied, or once the worker stops: that of the
/// last entry here, which never decodes. An entry of the leader itself records the checksum.
#[compio::test]
async fn a_worker_finishes_the_writes_of_a_leader() {
    let _logged = CapturedLogs::new(tracing::Level::ERROR);
    run("writes", async |dir| {
        let (shard, (log, db, mut commit)) = open_in(&dir, 0).await;
        let rejected = PutRequest {
            sequence_key_delta: vec![1],
            ..put("sequence", "v")
        };
        let checksum = ControlRequest {
            value: RecordChecksumRequest::default().into(),
            ..ControlRequest::default()
        };
        let broken = LogEntry {
            value: vec![0xff],
            ..entry(3, 0)
        };
        let entries = [
            entry(0, 0),
            write_entry(1, puts(vec![rejected])),
            control_entry(2, checksum),
            broken,
        ];
        let (pending, writes) = mpsc::unbounded_channel();
        let answers = [0, 1, 3].map(|offset| {
            let (resolver, answer) = promise();
            let write = PendingWrite {
                offset,
                proposed_at: Instant::now(),
                resolver,
                _room: None,
            };
            pending.send(write).unwrap();
            answer
        });
        let applying = Applying::new(&shard, 1, log.reader(), commit.committed());
        let applying = applying.filter(None).finishing(writes);
        let worker = ApplyWorker::new(CancellationToken::new(), applying, db);
        commit_all(&log, &mut commit, entries.into()).await;

        let [applied, rejected, broken] = answers;
        assert_eq!(applied.await.unwrap().unwrap().offset, 0);
        let err = rejected.await.unwrap().unwrap_err();
        assert!(matches!(err, ShardError::WriteRejected(_)), "{err}");
        eventually(|| worker.reader.applied_offset() == 2).await;
        oxia_rt::sleep(Duration::from_millis(20)).await;
        close_files(log, worker.stop().await).await.unwrap();
        let err = broken.await.unwrap().unwrap_err();
        let expected = matches!(err, ShardError::EntryNotApplied { offset: 3 });
        assert!(expected, "{err}");
    })
    .await;
}
