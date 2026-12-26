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

use std::pin::pin;

use buffa::Message;
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{Notification, NotificationBatch, NotificationEntry};
use oxia_proto::proto::StorageEntry;
use oxia_proto::replication::Feature;
use oxia_rt::Runtime;
use roble::sim::SimFs;

use super::*;
use crate::notifications::tests::cache_notifications;
use crate::tests::{
    Logs, NAMESPACE, Stores, batch_key, enable_notifications, first_notification, offsets, open,
    poll_now, put, put_raw, puts, read_notifications, simulate, simulate_with_wal, stored_value,
    write, write_at,
};
use crate::{Database, DatabaseReader, Db, Factory};

/// The time of the passes that find every batch past its retention, in
/// milliseconds since the epoch, and that retention, as Go's
/// `newIdleNotificationsTrimmer`.
const IDLE_NOW: u64 = 3_600_000;
const IDLE_RETENTION: Duration = Duration::from_millis(1);

/// The database trims its batches from its open on, every tenth of the
/// retention, within 500 ms: a pass deletes the batches past the retention,
/// and keeps the later ones.
#[test]
fn test_notifications_trimmer_trims_every_tenth_of_the_retention() {
    let retention = Duration::from_millis(10);
    assert_eq!(
        trimming_interval(retention),
        MIN_NOTIFICATION_TRIMMING_INTERVAL
    );
    for cached in [false, true] {
        simulate(async move |stores| {
            let factory = keeping(&stores, retention);
            let db = open(&factory, NAMESPACE, 1, Some(Encoder::Natural)).await;
            let start = millis(SystemTime::now());
            if cached {
                cache_notifications(&db);
            }
            // The first fifty an hour before the open, the others an hour after
            for offset in 0..100 {
                let timestamp = if offset < 50 {
                    start - 3_600_000
                } else {
                    start + 3_600_000
                };
                write_notification_at(&db, offset, timestamp + offset as u64).await;
            }

            let name = format!("cached: {cached}");
            for _ in 0..100 {
                if first_notification(&db).await == 50 {
                    break;
                }
                oxia_rt::sleep(MIN_NOTIFICATION_TRIMMING_INTERVAL / 5).await;
            }
            assert_eq!(first_notification(&db).await, 50, "{name}");
            db.close().await.unwrap();
        });
    }
}

/// A pass that fails is logged, and the next one runs all the same.
#[test]
fn test_notifications_trimmer_run_keeps_trimming_after_failure() {
    assert_eq!(
        trimming_interval(Duration::from_millis(1)),
        MIN_NOTIFICATION_TRIMMING_INTERVAL
    );
    assert_eq!(
        trimming_interval(Duration::from_secs(10)),
        Duration::from_secs(1)
    );
    assert_eq!(
        trimming_interval(Duration::from_secs(60 * 60)),
        MAX_NOTIFICATION_TRIMMING_INTERVAL
    );
    // As in test_db_process_write_logs_operations_at_debug_level: with a
    // second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    let failures = {
        let logs = logs.clone();
        move || {
            let text = logs.text();
            text.lines()
                .filter(|line| line.contains("Failed to trim notifications"))
                .count()
        }
    };
    tracing::subscriber::with_default(subscriber, || {
        simulate(async move |stores| {
            let factory = keeping(&stores, Duration::from_millis(1));
            let db = open(&factory, NAMESPACE, 1, Some(Encoder::Natural)).await;
            put_raw(&db, &batch_key(0), &[0xff]).await;
            put_batch(&db, 1, 0).await;

            // Two passes fail on the batch that doesn't decode, and the next
            // trims it once it does
            for _ in 0..100 {
                if failures() >= 2 {
                    break;
                }
                oxia_rt::sleep(MIN_NOTIFICATION_TRIMMING_INTERVAL / 5).await;
            }
            assert!(failures() >= 2);
            assert_untrimmed(&db, "").await;
            put_batch(&db, 0, 0).await;
            for _ in 0..100 {
                if db.reader().trimmed_notifications_offset() == 1 {
                    break;
                }
                oxia_rt::sleep(MIN_NOTIFICATION_TRIMMING_INTERVAL / 5).await;
            }
            assert_eq!(db.reader().trimmed_notifications_offset(), 1);
            db.close().await.unwrap();
        });
    });
    let text = logs.text();
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.contains(" oxia_db::notifications::trimmer: "))
        .collect();
    let expected = format!(
        " WARN oxia_db::notifications::trimmer: Failed to trim notifications \
         namespace=\"{NAMESPACE}\" shard=1 error={}",
        DbError::CorruptedRecord {
            key: batch_key(0),
            source: buffa::DecodeError::UnexpectedEof,
        }
    );
    assert!(lines.len() >= 2, "{lines:#?}");
    assert!(lines.iter().all(|line| *line == expected), "{lines:#?}");
}

/// Closing the database stops the trimmer at once, rather than after its next
/// pass, and the store closes: it opens again. So does dropping it. Not in the
/// Go tests.
#[test]
fn test_notifications_trimmer_stops_when_database_closes() {
    simulate(async move |stores| {
        // The close doesn't wait out the interval of the passes, 5 minutes for
        // the default retention
        let closes = Duration::from_secs(60);
        let db = stores.open(Encoder::Natural).await;
        let closed = oxia_rt::timeout(closes, db.close()).await;
        closed.expect("the close waited for a pass").unwrap();

        let db = stores.open(Encoder::Natural).await;
        drop(db);
        let db = stores.open(Encoder::Natural).await;
        let closed = oxia_rt::timeout(closes, db.close()).await;
        closed.expect("the close waited for a pass").unwrap();
    });
}

/// The trimmer ends at its next pass once the database it trims is gone, even without its context.
#[test]
fn test_notifications_trimmer_ends_once_the_store_is_gone() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let ctx = CancellationToken::new();
        let trimming = trim_periodically(db.reader().downgrade(), ctx, IDLE_RETENTION);
        db.close().await.unwrap();
        // Its next pass is 500 ms on
        oxia_rt::timeout(Duration::from_secs(10), trimming)
            .await
            .expect("the trimmer didn't end");
    });
}

/// A pass in progress runs to its end, though the trimmer is cancelled meanwhile, and the close
/// waits for it. Not in the Go tests.
#[test]
fn test_notifications_trimmer_close_waits_for_the_pass() {
    simulate_with_wal(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_batch(&db, 0, 0).await;
        let ctx = CancellationToken::new();
        let mut trimming = pin!(trim_periodically(
            db.reader().downgrade(),
            ctx.clone(),
            IDLE_RETENTION
        ));
        // The first pass waits on the disk, in its commit, and holds the changes
        stores.fs.pause_at(1);
        while db.reader.inner.scratch.try_lock().is_ok() {
            assert!(poll_now(trimming.as_mut()).is_pending());
            oxia_rt::sleep(MIN_NOTIFICATION_TRIMMING_INTERVAL / 50).await;
        }

        ctx.cancel();
        let mut close = pin!(db.close());
        // The close ends the database's own trimmer, then waits
        for _ in 0..10 {
            assert!(poll_now(close.as_mut()).is_pending());
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
        trimming.await;
        close.await.unwrap();
        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.reader().trimmed_notifications_offset(), 0);
        db.close().await.unwrap();
    });
}

#[test]
fn test_notifications_trimmer_trim_notifications() {
    for cached in [false, true] {
        simulate(async move |stores| {
            let db = stores.open(Encoder::Natural).await;
            if cached {
                // The pass drops the batches from the cache as well
                cache_notifications(&db);
            }
            let retention = Duration::from_millis(10);
            // A pass with no batch deletes none
            db.reader
                .inner
                .trim_notifications(at(0), retention)
                .await
                .unwrap();
            for offset in 0..100 {
                write_notification_at(&db, offset, offset as u64).await;
            }

            // The time of each pass, and the first batch retained after it.
            // Go's trimmer runs a pass every tenth of the retention: the
            // second one at the time 15 finds the first batch left retained
            for (now, first) in [(0, 0), (3, 0), (15, 6), (15, 6), (75, 66), (120, -1)] {
                db.reader
                    .inner
                    .trim_notifications(at(now), retention)
                    .await
                    .unwrap();
                let name = format!("cached: {cached}, now: {now}");
                assert_eq!(first_notification(&db).await, first, "{name}");
            }
            // With every batch deleted, a read from one of them fails
            let mut reader = db.reader().notifications(-1);
            let err = read_notifications(&mut reader).await.unwrap_err();
            let trimmed = matches!(
                err,
                DbError::NotificationsTrimmed {
                    trimmed: 99,
                    start: 0
                }
            );
            assert!(trimmed, "cached: {cached}: {err}");
            db.close().await.unwrap();
        });
    }
}

/// The database records the offset of the last batch that the retention
/// deleted, outside the checksum: a read that would skip some of them fails,
/// even once the database is opened again. The record is the one that Go
/// writes, with the time of the pass.
#[test]
fn test_notifications_trimmer_trimmed_offset() {
    for cached in [false, true] {
        simulate(async move |stores| {
            let db = stores.open(Encoder::Natural).await;
            db.reader.inner.enable_feature(Feature::FEATURE_DB_CHECKSUM);
            if cached {
                cache_notifications(&db);
            }
            assert_eq!(db.reader().trimmed_notifications_offset(), -1);
            for offset in 0..10 {
                write_notification_at(&db, offset, offset as u64).await;
            }
            let checksum = db.checksum();

            // The batches up to offset 4 are past the retention
            db.reader
                .inner
                .trim_notifications(at(14), Duration::from_millis(10))
                .await
                .unwrap();
            let name = format!("cached: {cached}");
            assert_eq!(db.checksum(), checksum, "{name}");
            let record = stored_value(&db, TRIMMED_NOTIFICATIONS_KEY).await;
            let expected = StorageEntry {
                value: b"4".to_vec(),
                version_id: -1,
                creation_timestamp: 14,
                modification_timestamp: 14,
                ..Default::default()
            };
            assert_eq!(record, Some(expected.encode_to_vec()), "{name}");
            assert_trimmed(&db, &name).await;

            db.close().await.unwrap();
            let db = stores.open(Encoder::Natural).await;
            assert_trimmed(&db, &name).await;
            db.close().await.unwrap();
        });
    }
}

#[test]
fn test_notifications_trimmer_trim_notifications_fails_on_corrupted_first_batch() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_raw(&db, &batch_key(0), &[0xff]).await;
        put_batch(&db, 1, 1000).await;

        let trimmed = db
            .reader
            .inner
            .trim_notifications(at(IDLE_NOW), IDLE_RETENTION)
            .await;
        assert!(
            matches!(&trimmed, Err(DbError::CorruptedRecord { key, .. }) if *key == batch_key(0)),
            "{trimmed:?}"
        );
        assert_untrimmed(&db, "").await;
        db.close().await.unwrap();
    });
}

#[test]
fn test_notifications_trimmer_trim_notifications_fails_on_corrupted_batch_in_binary_search() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        for offset in 0..5 {
            put_batch(&db, offset, 1000).await;
        }
        // The first batch that the binary search reads over [0, 4]
        put_raw(&db, &batch_key(2), &[0xff]).await;

        let trimmed = db
            .reader
            .inner
            .trim_notifications(at(IDLE_NOW), IDLE_RETENTION)
            .await;
        assert!(
            matches!(&trimmed, Err(DbError::CorruptedRecord { key, .. }) if *key == batch_key(2)),
            "{trimmed:?}"
        );
        assert_untrimmed(&db, "").await;
        db.close().await.unwrap();
    });
}

/// A pass fails on the entry of a client's put under the prefix of the
/// batches, where the binary search reads it: at the key of an offset without
/// a batch, as one of a control request, or at a key past those of the
/// batches, which holds an offset. The fields of an entry don't have the wire
/// types of those of a batch, which Go's decode refuses too: without a value,
/// the time of its creation, which a leader stamps past the epoch, still
/// differs. Not in the Go tests.
#[test]
fn test_notifications_trimmer_trim_notifications_fails_on_client_entry() {
    let past = b"__oxia/notifications/5".to_vec();
    for (key, value) in [(batch_key(2), "v"), (batch_key(2), ""), (past, "")] {
        simulate(async move |stores| {
            let db = stores.open(Encoder::Natural).await;
            for offset in [0, 1, 3, 4] {
                put_batch(&db, offset, 1000).await;
            }
            // Without a batch of its own, past the others
            enable_notifications(&db, false);
            let request = puts(vec![put(&key, value)]);
            write_at(&db, &request, 5, 1000).await.unwrap();

            let trimmed = db
                .reader
                .inner
                .trim_notifications(at(IDLE_NOW), IDLE_RETENTION)
                .await;
            let name = format!("{:?}, {value:?}", String::from_utf8_lossy(&key));
            assert!(
                matches!(&trimmed, Err(DbError::CorruptedRecord { key: found, .. })
                    if *found == key),
                "{name}: {trimmed:?}"
            );
            assert_untrimmed(&db, &name).await;
            db.close().await.unwrap();
        });
    }
}

/// A pass fails when the store fails, and deletes nothing, nor records a
/// trimmed offset: the next pass deletes the batches. Go fails the scans, the
/// read of the first batch, the range deletion and the commit, and the put of
/// the trimmed offset, but the deletion and the put fail only past 4 GiB in
/// roble. The simulated filesystem fails each of the operations of the pass
/// in turn, in the log of a store that keeps one, from a cache that holds
/// only what the open read: the batches are in blocks of their own, after the
/// records of a write, and the last one, which the open reads, is larger than
/// the cache, which doesn't keep it. The scans of the first and of the last
/// batch fail, the reads of the binary search, and the commit.
#[test]
fn test_notifications_trimmer_trim_notifications_fails_when_storage_fails() {
    Runtime::block_on_compio(|runtime| async move {
        // A key longer than a block of a table, of 16 KiB, and one longer than
        // the cache, of 1 MiB
        let key = vec![b'k'; 20 * 1024];
        let last_key = vec![b'k'; 2 << 20];
        let mut failed_ops = Vec::new();
        for n in 1.. {
            let stores = Stores::new(runtime.clone(), true);
            let db = stores.open(Encoder::Natural).await;
            enable_notifications(&db, false);
            write(&db, &puts(vec![put("a", "v")]), 0).await.unwrap();
            for offset in 0..5 {
                let key = if offset == 4 { &last_key } else { &key };
                put_raw(&db, &batch_key(offset), &batch_of(offset, 1000, key)).await;
            }
            db.reader.inner.kv.flush().await.unwrap();
            db.close().await.unwrap();

            let factory = stores.cold_factory();
            let db = open(&factory, NAMESPACE, 1, None).await;
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let trimmed = db
                .reader
                .inner
                .trim_notifications(at(IDLE_NOW), IDLE_RETENTION)
                .await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            let error = trimmed.err().map(|err| err.to_string());
            if let Some(err) = &error {
                assert!(err.contains("simulated failure"), "{n}: {err}");
                assert_untrimmed(&db, &format!("{n}")).await;
                db.reader
                    .inner
                    .trim_notifications(at(IDLE_NOW), IDLE_RETENTION)
                    .await
                    .unwrap();
            }
            assert_eq!(db.reader().trimmed_notifications_offset(), 4, "{n}");
            assert_eq!(stored_value(&db, &batch_key(4)).await, None, "{n}");
            db.close().await.unwrap();
            if let Some(err) = error {
                let (_, op) = err.rsplit_once(' ').unwrap();
                failed_ops.push(op.to_owned());
            }
            if !failed {
                break;
            }
        }
        // The reads of the scans of the first and of the last batch, and of the
        // binary search from offsets 2, 3 and 4, then the commit
        let expected = [
            "(Read)", "(Read)", "(Read)", "(Read)", "(Read)", "(Write)", "(Sync)",
        ];
        assert_eq!(failed_ops, expected);
    })
    .expect("compio starts");
}

/// A pass fails on a key among those of the batches that holds no offset: the
/// first, the last, or the one that the binary search reads. Go reads an
/// offset from each of these keys, from the hex digits that it starts with,
/// and its test moves the bounds of its scans onto a key that starts with
/// none.
#[test]
fn test_notifications_trimmer_get_first_last_fails_on_invalid_key() {
    // The name of a case, the suffixes of the keys of its batches, and the
    // one that holds no offset, which sorts among them
    type Case = (&'static str, &'static [&'static [u8]], &'static [u8]);
    let cases: [Case; 4] = [
        ("first", &[b"0z"], b"0z"),
        ("first, not UTF-8", &[b"0\xff"], b"0\xff"),
        ("last", &[b"0000000000000000", b"6z"], b"6z"),
        (
            "binary search",
            &[b"0000000000000000", b"0z", b"1000000000000000"],
            b"0z",
        ),
    ];
    for (name, suffixes, invalid) in cases {
        simulate(async move |stores| {
            let db = stores.open(Encoder::Natural).await;
            for suffix in suffixes {
                let key = [NOTIFICATIONS_PREFIX, suffix].concat();
                put_raw(&db, &key, &batch_at(0, 1000)).await;
            }

            let trimmed = db
                .reader
                .inner
                .trim_notifications(at(IDLE_NOW), IDLE_RETENTION)
                .await;
            let expected = [NOTIFICATIONS_PREFIX, invalid].concat();
            assert!(
                matches!(&trimmed, Err(DbError::InvalidNotificationKey { key })
                    if *key == expected),
                "{name}: {trimmed:?}"
            );
            assert_eq!(db.reader().trimmed_notifications_offset(), -1, "{name}");
            for suffix in suffixes {
                let key = [NOTIFICATIONS_PREFIX, suffix].concat();
                let suffix = suffix.escape_ascii();
                assert!(stored_value(&db, &key).await.is_some(), "{name}: {suffix}");
            }
            db.close().await.unwrap();
        });
    }
}

/// The binary search over offsets with gaps reads from offsets without a
/// batch, whose next batch is past the end of the offsets that it searches.
#[test]
fn test_notifications_trimmer_trim_notifications_with_sparse_offsets() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_batch(&db, 0, 0).await;
        // Within the retention
        put_batch(&db, 10, IDLE_NOW).await;

        db.reader
            .inner
            .trim_notifications(at(IDLE_NOW), IDLE_RETENTION)
            .await
            .unwrap();
        assert_eq!(db.reader().trimmed_notifications_offset(), 0);
        assert_eq!(stored_value(&db, &batch_key(0)).await, None);
        assert!(stored_value(&db, &batch_key(10)).await.is_some());
        db.close().await.unwrap();
    });
}

/// A batch is trimmed whatever the number of the notifications that it
/// carries, and of the fields that this version doesn't know, as Go decodes
/// it with no limit on them. Not in the Go tests.
#[test]
fn test_notifications_trimmer_trims_batches_of_any_size() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        // More notifications, empty, and unknown fields than buffa decodes by
        // default
        let entry = size_of::<oxia_proto::io::oxia::proto::v1::NotificationEntryView<'_>>();
        let notifications = buffa::DEFAULT_ELEMENT_MEMORY_LIMIT / entry + 1;
        let unknown_fields = buffa::DEFAULT_UNKNOWN_FIELD_LIMIT + 1;
        let mut batch = batch_at(0, 1000);
        for _ in 0..notifications {
            // The field 4, of 0 bytes
            batch.extend_from_slice(&[0x22, 0x00]);
        }
        for _ in 0..unknown_fields {
            // The field 5, a varint of 0
            batch.extend_from_slice(&[0x28, 0x00]);
        }
        put_raw(&db, &batch_key(0), &batch).await;
        put_batch(&db, 1, IDLE_NOW).await;

        db.reader
            .inner
            .trim_notifications(at(IDLE_NOW), IDLE_RETENTION)
            .await
            .unwrap();
        assert_eq!(db.reader().trimmed_notifications_offset(), 0);
        assert_eq!(stored_value(&db, &batch_key(0)).await, None);
        db.close().await.unwrap();
    });
}

/// The time `millis` milliseconds after the epoch.
fn at(millis: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(millis)
}

/// The factory of `stores`, whose databases keep their notifications for `retention`.
fn keeping(stores: &Stores, retention: Duration) -> Factory<SimFs> {
    let mut factory = stores.cold_factory();
    factory.config.notifications_retention = retention;
    factory
}

/// Applies at `offset`, at the time `timestamp`, a put of the key
/// `key-<offset>`.
async fn write_notification_at(db: &Db<SimFs>, offset: i64, timestamp: u64) {
    let request = puts(vec![put(format!("key-{offset}"), "0")]);
    write_at(db, &request, offset, timestamp).await.unwrap();
}

/// Puts the batch at `offset`, of the time `timestamp`, past the database, as
/// Go's `putNotificationBatchAt`.
async fn put_batch(db: &Db<SimFs>, offset: i64, timestamp: u64) {
    put_raw(db, &batch_key(offset), &batch_at(offset, timestamp)).await;
}

/// The bytes of the batch at `offset`, of the time `timestamp`, with one
/// notification.
fn batch_at(offset: i64, timestamp: u64) -> Vec<u8> {
    batch_of(offset, timestamp, b"a")
}

/// The bytes of the batch at `offset`, of the time `timestamp`, with one
/// notification, of `key`.
fn batch_of(offset: i64, timestamp: u64, key: &[u8]) -> Vec<u8> {
    NotificationBatch {
        offset,
        timestamp,
        notifications: vec![NotificationEntry {
            key: Some(key.to_vec()),
            value: Notification::default().into(),
            ..Default::default()
        }],
        ..Default::default()
    }
    .encode_to_vec()
}

/// Checks that the retention deleted the batches up to offset 4, of those
/// from 0 to 9 that `db` stored.
async fn assert_trimmed(db: &Db<SimFs>, name: &str) {
    assert_eq!(db.reader().trimmed_notifications_offset(), 4, "{name}");
    for start in [-1, 0, 4] {
        let mut reader = db.reader().notifications(start - 1);
        let err = read_notifications(&mut reader).await.unwrap_err();
        let trimmed = matches!(err, DbError::NotificationsTrimmed { trimmed: 4, start: from }
            if from == start);
        assert!(trimmed, "{name}, {start}: {err}");
        let expected = format!(
            "the retention deleted the notifications up to offset 4, reading from offset {start}"
        );
        assert_eq!(err.to_string(), expected, "{name}");
    }
    let mut reader = db.reader().notifications(4);
    let batches = read_notifications(&mut reader).await.unwrap().unwrap();
    assert_eq!(offsets(&batches), [5, 6, 7, 8, 9], "{name}");
}

/// Checks that a pass deleted none of the batches that `db` stores from
/// offset 0 on, nor recorded a trimmed offset.
async fn assert_untrimmed(db: &Db<SimFs>, name: &str) {
    assert_eq!(db.reader().trimmed_notifications_offset(), -1, "{name}");
    assert!(stored_value(db, &batch_key(0)).await.is_some(), "{name}");
}

/// `time` in milliseconds since the epoch.
fn millis(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}
