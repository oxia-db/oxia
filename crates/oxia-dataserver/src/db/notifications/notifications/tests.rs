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

#![cfg_attr(target_env = "msvc", allow(dead_code, unused_imports))]

use std::ops::Range;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use buffa::{Message, MessageField, MessageView};
use oxia_common::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    Notification, NotificationBatch, NotificationEntry, NotificationType, Status, WriteRequest,
    WriteRequestView, WriteResponse,
};
use oxia_proto::replication::Feature;
#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;
use roble::sim::SimFs;

use super::super::cache;
use super::notifications::{decode_notification_batch, parse_notification_batch};
use super::*;
use crate::db::tests::{
    Logs, NAMESPACE, WakeCounter, batch_key, delete, delete_range, delete_range_statuses,
    first_notification, notification_keys, offsets, poll_now, put, put_raw, puts,
    read_notifications, simulate, stored_value, write, write_notification, write_with,
};
use crate::db::{Db, DbError, NoOpCallback};

/// The bytes of each batch are those that Go encodes, which the versions
/// before it encoded from a map of the notifications by key: the golden bytes
/// of `TestNotificationBatchGoldenBytes`. The keys are added out of order, and
/// sealing and encoding the batch again gives the same bytes.
#[test]
fn test_notification_batch_golden_bytes() {
    let created = NotificationType::KEY_CREATED;
    let modified = NotificationType::KEY_MODIFIED;
    let cases: [(i64, i64, u64, &[Add], &str); 4] = [
        (0, 0, 0, &[], ""),
        (5, 42, 1234567890, &[], "0805102a19d202964900000000"),
        (
            1,
            9,
            99,
            &[(created, b"key-b", Some(7), None)],
            "08011009196300000000000000220b0a056b65792d6212021007",
        ),
        (
            3,
            11,
            100,
            &[
                (NotificationType::KEY_DELETED, b"z", None, None),
                (modified, b"a", Some(7), None),
                (
                    NotificationType::KEY_RANGE_DELETED,
                    b"m/n/o",
                    None,
                    Some(b"range-end"),
                ),
                (created, b"", None, None),
            ],
            "0803100b19640000000000000022040a00120022090a016112040801100722160a056d2f6e2f6f120d\
             08031a0972616e67652d656e6422070a017a12020802",
        ),
    ];
    for (shard, offset, timestamp, adds, golden) in cases {
        let mut notifications = notifications(shard, offset, timestamp, adds);
        let encoded = seal_and_encode(&mut notifications);
        assert_eq!(hex(&encoded), golden, "{adds:?}");
        assert_eq!(seal_and_encode(&mut notifications), encoded, "{adds:?}");
        assert_eq!(encoded, owned(&notifications).encode_to_vec(), "{adds:?}");
    }

    // Many keys, added in reverse order: an order that isn't sorted is
    // unlikely to give the golden bytes
    let keys: Vec<String> = (0..30).map(|i| format!("key-{:04}", 9999 - i)).collect();
    let adds: Vec<Add> = keys
        .iter()
        .enumerate()
        .map(|(i, key)| (modified, key.as_bytes(), Some(i as i64), None))
        .collect();
    let mut notifications = notifications(2, 1, 1, &adds);
    let encoded = seal_and_encode(&mut notifications);
    assert_eq!(hex(&encoded), MANY_KEYS_GOLDEN);
    assert_eq!(encoded, owned(&notifications).encode_to_vec());
}

/// The golden bytes of the batch of 30 keys of
/// `TestNotificationBatchGoldenBytes`.
const MANY_KEYS_GOLDEN: &str = "\
    0802100119010000000000000022100a086b65792d3939373012040801101d22100a086b65792d3939373112\
    040801101c22100a086b65792d3939373212040801101b22100a086b65792d3939373312040801101a22100a\
    086b65792d3939373412040801101922100a086b65792d3939373512040801101822100a086b65792d393937\
    3612040801101722100a086b65792d3939373712040801101622100a086b65792d3939373812040801101522\
    100a086b65792d3939373912040801101422100a086b65792d3939383012040801101322100a086b65792d39\
    39383112040801101222100a086b65792d3939383212040801101122100a086b65792d393938331204080110\
    1022100a086b65792d3939383412040801100f22100a086b65792d3939383512040801100e22100a086b6579\
    2d3939383612040801100d22100a086b65792d3939383712040801100c22100a086b65792d39393838120408\
    01100b22100a086b65792d3939383912040801100a22100a086b65792d393939301204080110092210\
    0a086b65792d3939393112040801100822100a086b65792d3939393212040801100722100a086b65792d3939\
    393312040801100622100a086b65792d3939393412040801100522100a086b65792d39393935120408011004\
    22100a086b65792d3939393612040801100322100a086b65792d3939393712040801100222100a086b65792d\
    3939393812040801100122100a086b65792d39393939120408011000";

/// The last notification of a key supersedes the ones before it, as in
/// `TestNotificationsSealDeduplicates`: the batch is the one of a write that
/// did only the last.
#[test]
fn test_notifications_seal_deduplicates() {
    let mut notifications = Notifications::default();
    notifications.start(true, 1, 5, 100);
    notifications.modified(b"a", 7, 0);
    notifications.modified(b"b", 8, 1);
    notifications.deleted(b"a");
    let encoded = seal_and_encode(&mut notifications);

    let batch = NotificationBatch::decode_from_slice(&encoded).unwrap();
    let kinds: Vec<_> = batch
        .notifications
        .iter()
        .map(|entry| (entry.key.clone().unwrap(), entry.value.r#type))
        .collect();
    assert_eq!(
        kinds,
        [
            (b"a".to_vec(), NotificationType::KEY_DELETED.into()),
            (b"b".to_vec(), NotificationType::KEY_MODIFIED.into()),
        ]
    );

    let mut direct = Notifications::default();
    direct.start(true, 1, 5, 100);
    direct.deleted(b"a");
    direct.modified(b"b", 8, 1);
    assert_eq!(seal_and_encode(&mut direct), encoded);
}

/// The same key notified twice with the empty key, which takes no room among
/// the keys, keeps the last notification too.
#[test]
fn test_notifications_seal_keeps_last_of_empty_key() {
    let mut notifications = Notifications::default();
    notifications.start(true, 1, 5, 100);
    notifications.modified(b"", 1, 0);
    notifications.deleted(b"");
    notifications.modified(b"", 2, 1);
    seal_and_encode(&mut notifications);
    let batch = owned(&notifications);
    assert_eq!(batch.notifications.len(), 1);
    assert_eq!(batch.notifications[0].value.version_id, Some(2));
}

/// A write records no notification of an internal key, nor of a range that
/// starts with one, nor any notification at all when the notifications are
/// disabled.
#[test]
fn test_notifications_leave_out_internal_keys_and_disabled() {
    let mut notifications = Notifications::default();
    notifications.start(true, 1, 5, 100);
    notifications.modified(b"__oxia/a", 1, 0);
    notifications.deleted(b"__oxia/b");
    notifications.deleted_range(b"__oxia/c", b"__oxia/d");
    notifications.deleted_range(b"a", b"__oxia/e");
    seal_and_encode(&mut notifications);
    let keys: Vec<_> = owned(&notifications)
        .notifications
        .into_iter()
        .map(|entry| entry.key.unwrap())
        .collect();
    assert_eq!(keys, [b"a".to_vec()]);

    notifications.start(false, 1, 6, 100);
    notifications.modified(b"a", 1, 0);
    assert!(notifications.pending.is_empty());
}

/// The key of a batch is the offset in 16 hexadecimal digits, and a negative
/// offset has a sign, as Go's `%016x` formats them.
#[test]
fn test_notification_key() {
    let mut key = Vec::new();
    for (offset, digits) in [
        (0, "0000000000000000"),
        (255, "00000000000000ff"),
        (i64::MAX, "7fffffffffffffff"),
        (-1, "-000000000000001"),
        (i64::MIN, "-8000000000000000"),
    ] {
        notification_key(offset, &mut key);
        assert_eq!(key, format!("__oxia/notifications/{digits}").as_bytes());
    }
}

/// The offset of a batch and the number of its notifications are read without
/// decoding it, and a batch cut short fails, as in Go.
#[test]
fn test_parse_notification_batch() {
    let modified = NotificationType::KEY_MODIFIED;
    let keys: Vec<String> = (0..30).map(|i| format!("key-{i}")).collect();
    let many: Vec<Add> = keys
        .iter()
        .enumerate()
        .map(|(i, key)| (modified, key.as_bytes(), Some(i as i64), None))
        .collect();
    let cases: [(i64, i64, u64, &[Add]); 4] = [
        (0, 0, 0, &[]),
        (5, 42, 1234567890, &[]),
        (
            3,
            11,
            100,
            &[
                (modified, b"a", Some(7), None),
                (NotificationType::KEY_DELETED, b"z", None, None),
            ],
        ),
        (2, 1 << 40, 1, &many),
    ];
    for (i, (shard, offset, timestamp, adds)) in cases.into_iter().enumerate() {
        let mut notifications = notifications(shard, offset, timestamp, adds);
        let encoded = seal_and_encode(&mut notifications);
        let parsed = parse_notification_batch(&encoded).unwrap();
        assert_eq!(parsed, (offset, adds.len()), "batch {i}");
        if let Some((_, cut)) = encoded.split_last() {
            assert!(parse_notification_batch(cut).is_err(), "batch {i}");
        }
    }
}

/// The readers that keep up read the batches from the cache, as the database
/// stores them.
#[test]
fn test_db_notifications_read_from_cache() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let mut reader = db.notifications_reader(0);
        let mut stored = Vec::new();
        for offset in 0..3 {
            write_notification(&db, offset).await;
            let value = stored_value(&db, &batch_key(offset)).await.unwrap();
            stored.push((offset, value));
        }

        // Deleted behind the back of the tracker: only the cache has them now.
        // A read from the store would find none
        let mut batch = db.kv.write_batch();
        batch
            .delete_range(&batch_key(0), LAST_NOTIFICATION_KEY)
            .unwrap();
        batch.commit().await.unwrap();

        let mut batches = NotificationBatches::default();
        let read = db.read_next_notifications(&mut reader, &mut batches);
        assert!(read.await.unwrap());
        let read: Vec<(i64, Vec<u8>)> = batches
            .iter()
            .map(|(offset, bytes)| (offset, bytes.to_vec()))
            .collect();
        assert_eq!(read, stored);
        assert_eq!(batches.notifications(), 3);
        db.close().await.unwrap();
    });
}

/// A leader caches the batches once it has readers, while its followers never
/// do: the records, which feed the checksum of the database, are the same
/// either way.
#[test]
fn test_db_notifications_cache_checksum() {
    simulate(async |stores| {
        let mut replicas = Vec::new();
        for namespace in ["leader", "follower"] {
            let db = Db::open(&stores.factory, namespace, 1, Some(Encoder::Natural))
                .await
                .unwrap();
            db.enable_feature(Feature::FEATURE_DB_CHECKSUM);
            replicas.push(db);
        }
        cache_notifications(&replicas[0]);

        for offset in 0..5 {
            let request = WriteRequest {
                puts: vec![put(format!("k{offset}"), "v")],
                deletes: vec![delete(&format!("k{}", offset - 1))],
                ..Default::default()
            };
            for db in &mut replicas {
                write_with(db, &request, offset, offset as u64, &mut NoOpCallback)
                    .await
                    .unwrap();
            }
            assert!(!replicas[0].checksum().is_zero());
            let checksums = [replicas[0].checksum(), replicas[1].checksum()];
            assert_eq!(checksums[0], checksums[1], "offset {offset}");
        }
        assert!(caching(&replicas[0]));
        assert!(!caching(&replicas[1]));
        for db in replicas {
            db.close().await.unwrap();
        }
    });
}

/// A reader further behind than the cache reads from the store.
#[test]
fn test_db_notifications_behind_the_cache() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        cache_notifications(&db);

        let total = cache::MAX_BATCHES as i64 + 10;
        for offset in 0..total {
            write_notification(&db, offset).await;
        }

        // From the store, then from the cache
        for start in [0, total - 5] {
            let mut reader = db.notifications_reader(start);
            let batches = read_notifications(&db, &mut reader).await.unwrap();
            let batches = batches.unwrap();
            assert!(!batches.is_empty());
            for (offset, batch) in (start..).zip(&batches) {
                assert_eq!(batch.offset, offset);
                assert_eq!(notification_keys(batch), [format!("k{offset}")]);
            }
        }
        db.close().await.unwrap();
    });
}

/// A range deletion over the internal keys drops the cached batches, whose
/// records it might delete.
#[test]
fn test_db_delete_range_notification_records_cached() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        db.enable_feature(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS);
        cache_notifications(&db);

        for offset in 0..3 {
            write_notification(&db, offset).await;
        }
        let request = WriteRequest {
            delete_ranges: vec![delete_range(
                "__oxia/notifications/",
                "__oxia/notifications/~",
            )],
            ..Default::default()
        };
        let response = write(&db, &request, 3).await.unwrap();
        assert_eq!(delete_range_statuses(&response), [Status::OK]);

        // Only the batch of the range deletion itself is left
        assert_eq!(first_notification(&db).await, 3);
        db.close().await.unwrap();
    });
}

/// A range deletion of some of the batches drops the cached ones, and the
/// cache starts after the batch of the last write before it: a read of a
/// batch that the deletion left reads it from the store. Not in the Go tests.
#[test]
fn test_notifications_tracker_records_deleted_reads_the_batches_left() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        db.enable_feature(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS);
        cache_notifications(&db);

        for offset in 0..3 {
            write_notification(&db, offset).await;
        }
        // Up to the batch of the last write, excluded
        let request = WriteRequest {
            delete_ranges: vec![delete_range(
                "__oxia/notifications/",
                "__oxia/notifications/0000000000000002",
            )],
            ..Default::default()
        };
        let response = write(&db, &request, 3).await.unwrap();
        assert_eq!(delete_range_statuses(&response), [Status::OK]);

        let mut reader = db.notifications_reader(2);
        let batches = read_notifications(&db, &mut reader).await.unwrap();
        assert_eq!(batches.as_deref().map(offsets), Some(vec![2, 3]));
        db.close().await.unwrap();
    });
}

/// A write whose notifications are disabled makes no batch visible: once they
/// are enabled again, a reader from its offset waits for the next batch,
/// rather than read from the cache one that the store doesn't hold. Go gives
/// the tracker no batch for such a write. Not in the Go tests.
#[test]
fn test_notifications_tracker_committed_skips_disabled_notifications() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        cache_notifications(&db);
        write_notification(&db, 0).await;
        db.enable_notifications(false);
        write(&db, &puts(vec![put("a", "v")]), 1).await.unwrap();
        db.enable_notifications(true);

        let mut reader = db.notifications_reader(1);
        assert!(
            read_notifications(&db, &mut reader)
                .await
                .unwrap()
                .is_none()
        );
        write_notification(&db, 2).await;
        let batches = read_notifications(&db, &mut reader).await.unwrap();
        assert_eq!(batches.as_deref().map(offsets), Some(vec![2]));
        db.close().await.unwrap();
    });
}

/// A commit wakes every reader that waits for its batch, and none that left:
/// each subscriber waits with a reader of its own. Not in the Go tests, whose
/// readers wait on one condition variable, which a commit broadcasts to.
#[test]
fn test_notifications_tracker_committed_wakes_the_waiting_readers() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let wakes: [Arc<WakeCounter>; 3] = Default::default();
        let mut readers: Vec<_> = wakes.iter().map(|_| db.notifications_reader(0)).collect();
        for (reader, wakes) in readers.iter_mut().zip(&wakes) {
            let waker = Waker::from(Arc::clone(wakes));
            let wait = pin!(reader.wait()).poll(&mut Context::from_waker(&waker));
            assert!(wait.is_pending());
        }
        // The last one leaves
        drop(readers.pop());

        write_notification(&db, 0).await;
        let counts: Vec<usize> = wakes.iter().map(|wakes| wakes.count()).collect();
        assert_eq!(counts, [1, 1, 0]);
        db.close().await.unwrap();
    });
}

/// A batch decodes whatever the number of the notifications that it carries,
/// and of the fields that this version doesn't know, as Go decodes it with no
/// limit on them. Not in the Go tests.
#[test]
fn test_decode_notification_batch_of_any_size() {
    // More notifications, empty, and unknown fields than buffa decodes by
    // default
    let notifications = buffa::DEFAULT_ELEMENT_MEMORY_LIMIT / size_of::<NotificationEntry>() + 1;
    let mut batch = Vec::new();
    for _ in 0..notifications {
        // The field 4, of 0 bytes
        batch.extend_from_slice(&[0x22, 0x00]);
    }
    for _ in 0..=buffa::DEFAULT_UNKNOWN_FIELD_LIMIT {
        // The field 5, a varint of 0
        batch.extend_from_slice(&[0x28, 0x00]);
    }

    let decoded = decode_notification_batch(&batch).unwrap();
    assert_eq!(decoded.notifications.len(), notifications);
    assert!(decode_notification_batch(&[0xff]).is_err());
}

#[test]
fn test_parse_notification_batch_rejects_malformed_data() {
    // A tag cut short, and the offset cut short after its tag
    for data in [&[0xff][..], &[0x10, 0xff]] {
        assert!(parse_notification_batch(data).is_err(), "{data:?}");
    }
}

/// A read fails on a batch that the store holds damaged.
#[test]
fn test_notifications_tracker_read_next_notifications_fails_on_corrupted_batch() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_raw(&db, &batch_key(0), &[0xff]).await;
        db.close().await.unwrap();

        // Reopened, the database reads the batch from the store
        let db = stores.open(Encoder::Natural).await;
        let mut reader = db.notifications_reader(0);
        let err = read_notifications(&db, &mut reader).await.unwrap_err();
        assert!(
            matches!(&err, DbError::CorruptedRecord { key, .. } if *key == batch_key(0)),
            "{err}"
        );
        db.close().await.unwrap();
    });
}

/// A reader that waits logs it at the debug level, with Go's message.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: logs captured on the test thread")]
fn test_notifications_tracker_read_next_notifications_logs_wait_at_debug_level() {
    // As in test_db_process_write_logs_operations_at_debug_level: with a
    // second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        simulate(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            let mut reader = db.notifications_reader(0);
            assert!(poll_now(reader.wait()).is_pending());
            db.close().await.unwrap();
        });
    });
    let text = logs.text();
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.contains(" oxia_dataserver::db::notifications: "))
        .collect();
    assert_eq!(
        lines,
        [
            "DEBUG oxia_dataserver::db::notifications: Waiting for notification to be available \
             start_offset=0 last_notification_offset=-1"
        ]
    );
}

/// A read fails when the store fails to read the batches, rather than return
/// those that it read, and the reader reads them again. Go fails the making
/// of the iterator, and the read of the value of the first batch: the
/// simulated filesystem fails each of the operations of the read in turn,
/// from a cache that is empty. The close leaves two tables in L0, which the
/// next open compacts into one, as Pebble does: the open reads the ends of
/// that table, and the read of the batches between them takes four reads of
/// its blocks, each of which fails.
#[test]
fn test_notifications_tracker_read_next_notifications_fails_when_read_fails() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let mut x: u32 = 0x9e37_79b9;
        let key: Vec<u8> = (0..40 * 1024)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                b'a' + (x % 26) as u8
            })
            .collect();
        for offset in 0..12 {
            let created = NotificationType::KEY_CREATED;
            let adds: [Add; 1] = [(created, &key, Some(offset), None)];
            let mut notifications = notifications(1, offset, 0, &adds);
            let batch = seal_and_encode(&mut notifications);
            put_raw(&db, &batch_key(offset), &batch).await;
        }
        db.kv.flush().await.unwrap();
        write_notification(&db, 12).await;
        db.close().await.unwrap();
        let db = Db::open(&stores.cold_factory(), NAMESPACE, 1, None)
            .await
            .unwrap();
        db.close().await.unwrap();

        let mut failures = 0;
        for n in 1.. {
            let db = Db::open(&stores.cold_factory(), NAMESPACE, 1, None)
                .await
                .unwrap();
            let mut reader = db.notifications_reader(0);
            let mut batches = NotificationBatches::default();
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let read = db.read_next_notifications(&mut reader, &mut batches).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            match read {
                Ok(found) => {
                    assert!(!failed, "{n}: the failure is ignored");
                    assert!(found);
                }
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    failures += 1;
                    // The reader is still at the first batch
                    let found = db.read_next_notifications(&mut reader, &mut batches).await;
                    assert!(found.unwrap(), "{n}");
                }
            }
            let offsets: Vec<i64> = batches.iter().map(|(offset, _)| offset).collect();
            assert_eq!(offsets, (0..=12).collect::<Vec<_>>(), "{n}");
            db.close().await.unwrap();
            if !failed {
                break;
            }
        }
        assert_eq!(failures, 4);
    });
}

/// Once the cache holds its most batches, a write that caches its batch
/// allocates as many bytes as one that doesn't (D39): it encodes the batch
/// into a buffer that it reuses, which the cache copies into the room of the
/// batch that it drops. Not in the Go tests.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_notifications_tracker_cached_write_allocations() {
    simulate(async |stores| {
        let mut dbs = Vec::new();
        for namespace in ["cached", "uncached"] {
            let db = Db::open(&stores.factory, namespace, 1, Some(Encoder::Natural))
                .await
                .unwrap();
            dbs.push(db);
        }
        cache_notifications(&dbs[0]);
        // Batches of the same size, beyond the first ones, which fill the
        // cache
        let request = puts(vec![put("k", "v")]);
        let total = 2 * cache::MAX_BATCHES as i64;
        for db in &mut dbs {
            for offset in 0..total {
                write(db, &request, offset).await.unwrap();
            }
        }

        let bytes = request.encode_to_vec();
        let mut counts = Vec::new();
        for db in &mut dbs {
            let view = WriteRequestView::decode_view(&bytes).unwrap();
            let mut response = WriteResponse::default();
            let (n, poll) = allocated_bytes(|| {
                poll_now(db.process_write(view, total, 0, &mut NoOpCallback, &mut response))
            });
            assert!(matches!(poll, Poll::Ready(Ok(()))));
            counts.push(n);
        }
        assert_eq!(counts[0], counts[1]);
        assert!(caching(&dbs[0]));
        for db in dbs {
            db.close().await.unwrap();
        }
    });
}

/// A read from the cache, into batches whose buffers have grown, allocates
/// nothing (D39). Not in the Go tests.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_notifications_tracker_cached_read_allocations() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let mut reader = db.notifications_reader(0);
        let mut batches = NotificationBatches::default();
        // Batches of the same size
        for offsets in [0..4, 4..8] {
            for offset in offsets.clone() {
                write_notification(&db, offset).await;
            }
            let (n, read) =
                allocated_bytes(|| poll_now(db.read_next_notifications(&mut reader, &mut batches)));
            assert!(matches!(read, Poll::Ready(Ok(true))));
            let read: Vec<i64> = batches.iter().map(|(offset, _)| offset).collect();
            assert_eq!(read, Vec::from_iter(offsets.clone()));
            assert_eq!(n == 0, offsets.start > 0, "{offsets:?}: {n}");
        }
        db.close().await.unwrap();
    });
}

/// A notification to add: its type, key, version id and range end.
type Add<'a> = (NotificationType, &'a [u8], Option<i64>, Option<&'a [u8]>);

/// The notifications of a write, with `adds` added.
fn notifications(shard: i64, offset: i64, timestamp: u64, adds: &[Add]) -> Notifications {
    let mut notifications = Notifications::default();
    notifications.start(true, shard, offset, timestamp);
    for &(kind, key, version_id, key_range_last) in adds {
        notifications.add(kind, key, version_id, key_range_last);
    }
    notifications
}

/// Makes `db` cache the batches that it commits from then on, as its first
/// reader does, as Go's `cacheNotifications`.
pub(in crate::db::notifications) fn cache_notifications(db: &Db<SimFs>) {
    db.notifications_reader(i64::MAX);
}

/// Whether `db` caches the batches that it commits.
fn caching(db: &Db<SimFs>) -> bool {
    db.notifications_tracker.cache.borrow().is_some()
}

/// Seals the notifications, and encodes the batch.
fn seal_and_encode(notifications: &mut Notifications) -> Vec<u8> {
    notifications.seal();
    let mut encoded = Vec::with_capacity(notifications.encoded_len());
    notifications.encode(&mut encoded);
    assert_eq!(encoded.len(), notifications.encoded_len());
    encoded
}

/// The batch of the notifications, sealed, as an owned message.
fn owned(notifications: &Notifications) -> NotificationBatch {
    let text = |range: &Range<usize>| notifications.bytes[range.clone()].to_vec();
    NotificationBatch {
        shard: notifications.shard,
        offset: notifications.offset,
        timestamp: notifications.timestamp,
        notifications: notifications
            .pending
            .iter()
            .map(|pending| NotificationEntry {
                key: Some(text(&pending.key)),
                value: MessageField::some(Notification {
                    r#type: pending.kind.into(),
                    version_id: pending.version_id,
                    key_range_last: pending.key_range_last.as_ref().map(text),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

/// `bytes` in hexadecimal.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
