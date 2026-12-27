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

//! The tests of the trims, which the task that applies runs between two entries. Those of the
//! leader and of the follower have what it does with the entries.

use std::path::Path;
use std::task::Poll;
use std::time::Duration;

use buffa::{DecodeError, Message};
use oxia_db::tests::{CapturedLogs, Stores, batch_key, poll_now, put, put_raw, puts, write_entry};
use oxia_db::{DbError, Factory, FactoryConfig, INVALID_OFFSET};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{NotificationBatch, NotificationEntry};
use oxia_proto::replication::LogEntry;
use oxia_rt::Runtime;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use roble::sim::SimFs;

use super::super::replica::tests::started;
use super::*;
use crate::files::Files;
use crate::files::tests::open_on;
use crate::log::Log;
use crate::log::tests::{NAMESPACE, SEGMENT_SIZE, append_all, log_config_with, run};
use crate::rpc::tests::FakeReplicationRpc;

/// How long the databases keep their notifications: they are trimmed as often as they can be, every
/// 500 ms.
const RETENTION: Duration = Duration::from_millis(10);

/// The files of the shard 0 in term 1, which records notifications.
async fn open(runtime: &Runtime, dir: &Path) -> Files<SimFs, FakeReplicationRpc> {
    let config = FactoryConfig {
        data_dir: "data".into(),
        cache_size_mb: 1,
        notifications_retention: RETENTION,
        ..FactoryConfig::default()
    };
    let databases = Rc::new(Factory::new(SimFs::new(), runtime.clone(), config));
    let log_config = log_config_with(dir, SEGMENT_SIZE);
    open_on(databases, runtime.clone(), log_config, Rc::default(), 0).await
}

/// The entry at `offset` that puts a key at the time `timestamp`.
fn entry(offset: i64, timestamp: u64) -> LogEntry {
    LogEntry {
        timestamp,
        ..write_entry(offset, puts(vec![put(format!("key-{offset}"), "v")]))
    }
}

/// Has `log` hold `entries`, from the offset 0 on, which are committed.
async fn commit(log: &mut Log, entries: Vec<LogEntry>) {
    let last = entries.len() as i64 - 1;
    append_all(log.wal(), entries).await;
    log.commit_up_to(last);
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

/// The task trims the notifications every tenth of the retention, within 500 ms: those past the
/// retention go, and the later ones stay.
#[test]
fn test_notifications_trimmer_trims_every_tenth_of_the_retention() {
    for cached in [false, true] {
        run("trims", async move |runtime, dir| {
            let Files { mut log, replica } = open(&runtime, &dir).await;
            // From the first reader on, the database caches the batches
            let _reader = cached.then(|| replica.reader().notifications(INVALID_OFFSET));
            // The first fifty are of an hour ago, the others of an hour later
            let now = replica.env().now_millis();
            let entries = (0..100).map(|offset| {
                let hour = 3_600_000;
                entry(offset, if offset < 50 { now - hour } else { now + hour })
            });
            commit(&mut log, entries.collect()).await;
            let replica = started(replica);
            eventually(|| replica.reader().trimmed_notifications_offset() == 49).await;

            let mut kept = replica.reader().notifications(49);
            let kept = kept.next().await.unwrap();
            let offsets: Vec<_> = kept.iter().map(|(offset, _)| offset).collect();
            assert_eq!(offsets, Vec::from_iter(50..100), "cached: {cached}");
            Files { log, replica }.close().await.unwrap();
        });
    }
}

/// A trim that fails is logged, and the next one runs all the same.
#[test]
fn test_notifications_trimmer_run_keeps_trimming_after_failure() {
    let logs = CapturedLogs::new(tracing::Level::WARN);
    let failed = "Failed to trim notifications";
    run("failed-trims", async |runtime, dir| {
        let Files { log, replica } = open(&runtime, &dir).await;
        let replica = started(replica);
        put_raw(replica.reader(), &batch_key(0), &[0xff]).await;
        put_raw(replica.reader(), &batch_key(1), &batch(1)).await;
        eventually(|| logs.lines(failed).len() >= 2).await;
        let trimmed = replica.reader().trimmed_notifications_offset();
        assert_eq!(trimmed, INVALID_OFFSET);

        // The next one trims the batch, once it decodes
        put_raw(replica.reader(), &batch_key(0), &batch(0)).await;
        eventually(|| replica.reader().trimmed_notifications_offset() == 1).await;
        Files { log, replica }.close().await.unwrap();
    });
    let error = DbError::CorruptedRecord {
        key: batch_key(0),
        source: DecodeError::UnexpectedEof,
    };
    let expected = format!(
        "WARN oxia_shard_old::replica::applying: {failed} namespace=\"{NAMESPACE}\" shard=0 \
         error={error}"
    );
    let lines = logs.lines(failed);
    assert!(lines.iter().all(|line| *line == expected), "{lines:#?}");
}

/// The database says when the next trim is due, across the roles that have it. One that is due goes
/// ahead of the entries that wait, however many they are. Here it fails, so that the log tells when
/// it ran.
#[test]
fn test_notifications_trimmer_goes_ahead_of_the_entries() {
    let logs = CapturedLogs::new(tracing::Level::DEBUG);
    run("due", async |runtime, dir| {
        let Files { mut log, replica } = open(&runtime, &dir).await;
        put_raw(replica.reader(), &batch_key(0), &[0xff]).await;
        commit(&mut log, (0..100).map(|offset| entry(offset, 0)).collect()).await;
        oxia_rt::sleep(Duration::from_millis(500)).await;

        let replica = started(replica);
        eventually(|| replica.reader().applied_offset() == 99).await;
        Files { log, replica }.close().await.unwrap();
    });
    let lines = logs.lines(" oxia_shard_old::replica::applying: ");
    assert!(
        lines[0].contains("Failed to trim notifications"),
        "{lines:#?}"
    );
    let applied = lines.iter().filter(|line| line.contains("Applying"));
    assert_eq!(applied.count(), 100);
}

/// An entry that keeps failing to apply holds back those after it, and not the trims.
#[test]
fn test_notifications_trimmer_goes_on_while_an_entry_fails() {
    run("failed-entry", async |runtime, dir| {
        let damaged = LogEntry {
            value: vec![0xff],
            ..entry(1, 0)
        };
        let Files { mut log, replica } = open(&runtime, &dir).await;
        commit(&mut log, vec![entry(0, 0), damaged, entry(2, 0)]).await;
        let replica = started(replica);
        eventually(|| replica.reader().trimmed_notifications_offset() == 0).await;
        assert_eq!(replica.reader().applied_offset(), 0);
        Files { log, replica }.close().await.unwrap();
    });
}

/// A trim runs to its end, though the role ends meanwhile: the task then gives the database back.
/// Not in the Go tests.
#[test]
fn test_notifications_trimmer_close_waits_for_the_pass() {
    run("unfinished-trim", async |runtime, dir| {
        // The commits of a store that has a log of its own wait on the disk
        let stores = Stores::new(runtime.clone(), true);
        let db = stores.open_keeping(RETENTION).await;
        put_raw(db.reader(), &batch_key(0), &batch(0)).await;
        let reader = db.reader().clone();

        let files = open(&runtime, &dir).await;
        let ctx = CancellationToken::new();
        let mut task = pin!(Applying::new(&files.replica).run(db, ctx.clone()));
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
        files.close().await.unwrap();
    });
}

/// An entry allocates as many bytes in the task as the same one that is applied alone (D39).
#[test]
#[cfg(not(target_env = "msvc"))]
fn an_entry_allocates_nothing_in_the_task() {
    run("allocations", async |runtime, dir| {
        let allocated = async |in_task: bool| {
            let stores = Stores::new(runtime.clone(), false);
            let mut db = stores.open(Encoder::Natural).await;
            let mut files = open(&runtime, &dir.join(in_task.to_string())).await;
            let entries = (0..20).map(|offset| entry(offset, 0));
            append_all(files.log.wal(), entries).await;
            let (log, mut applying) = (&mut files.log, Applying::new(&files.replica));
            // The first ones grow the buffers
            log.commit_up_to(9);
            let allocated = if in_task {
                let ctx = CancellationToken::new();
                let mut task = pin!(applying.run(db, ctx.clone()));
                assert!(poll_now(task.as_mut()).is_pending());
                assert_eq!(log.reader().applied_offset(), 9);
                log.commit_up_to(19);
                let (allocated, applied) = allocated_bytes(|| poll_now(task.as_mut()));
                assert!(applied.is_pending());
                ctx.cancel();
                db = task.await;
                allocated
            } else {
                let applied = poll_now(applying.apply_up_to(&mut db, 9));
                assert!(matches!(applied, Poll::Ready(Ok(()))));
                log.commit_up_to(19);
                let (allocated, applied) =
                    allocated_bytes(|| poll_now(applying.apply_up_to(&mut db, 19)));
                assert!(matches!(applied, Poll::Ready(Ok(()))));
                drop(applying);
                allocated
            };
            assert_eq!(log.reader().applied_offset(), 19);
            db.close().await.unwrap();
            files.close().await.unwrap();
            allocated
        };
        assert_eq!(allocated(true).await, allocated(false).await);
    });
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
