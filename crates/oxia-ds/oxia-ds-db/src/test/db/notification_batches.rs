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

use super::*;

/// Each write records the notifications of its keys in a batch of its own,
/// at its offset, with the shard and the time of the write, and for each key
/// its last notification, with the version id of its put.
#[compio::test]
async fn test_db_notifications() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let created = NotificationType::KEY_CREATED;
        let modified = NotificationType::KEY_MODIFIED;
        let version =
            |response: &WriteResponse, i: usize| Some(response.puts[i].version.version_id);
        let summaries = async |db: &Db<DirFs>, start: i64| {
            let mut reader = db.reader().notifications(start - 1);
            let batches = read_notifications(&mut reader).await.unwrap();
            batches.unwrap().iter().map(summary).collect::<Vec<_>>()
        };

        let t0 = 1000;
        write_at(&mut db, &puts(vec![put("a", "0")]), 0, t0)
            .await
            .unwrap();
        let expected = [(1, 0, t0, vec![("a".into(), created, Some(0), None)])];
        assert_eq!(summaries(&db, 0).await, expected);

        let (t1, t2) = (1001, 1002);
        let request = puts(vec![put("a", "1")]);
        let w1 = write_at(&mut db, &request, 1, t1).await.unwrap();
        let request = puts(vec![put("b", "0")]);
        let w2 = write_at(&mut db, &request, 2, t2).await.unwrap();
        let expected = [
            (
                1,
                1,
                t1,
                vec![("a".into(), modified, version(&w1, 0), None)],
            ),
            (1, 2, t2, vec![("b".into(), created, version(&w2, 0), None)]),
        ];
        assert_eq!(summaries(&db, 1).await, expected);

        // The operations of a write, in one batch
        let t3 = 1003;
        let request = WriteRequest {
            puts: vec![put("c", "0"), put("d", "0")],
            deletes: vec![delete("a")],
            ..Default::default()
        };
        let w3 = write_at(&mut db, &request, 3, t3).await.unwrap();
        let notifications = vec![
            ("a".into(), NotificationType::KEY_DELETED, None, None),
            ("c".into(), created, version(&w3, 0), None),
            ("d".into(), created, version(&w3, 1), None),
        ];
        assert_eq!(summaries(&db, 3).await, [(1, 3, t3, notifications)]);

        // The puts of a key in a write notify it once
        let t4 = 1004;
        let request = puts(vec![put("x1", "0"), put("x1", "1")]);
        let w4 = write_at(&mut db, &request, 4, t4).await.unwrap();
        let expected = [(
            1,
            4,
            t4,
            vec![("x1".into(), modified, version(&w4, 1), None)],
        )];
        assert_eq!(summaries(&db, 4).await, expected);
        db.close().await.unwrap();
    })
    .await;
}

/// A batch notifies each key once, with its last operation, as Go does. A put
/// is notified with the type of the version that it wrote: KEY_CREATED for a
/// record never modified, KEY_MODIFIED otherwise, whatever the key held before
/// the batch. A range delete is notified under its start key.
#[compio::test]
async fn test_db_notifications_type_of_the_notified_version() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        db.reader
            .inner
            .enable_feature(Feature::FEATURE_ORDERED_WRITES);
        let created = NotificationType::KEY_CREATED;
        let version =
            |response: &WriteResponse, i: usize| Some(response.puts[i].version.version_id);
        let ordered = |op_index, request: PutRequest| PutRequest {
            op_index,
            ..request
        };
        let mut write = async |offset, request: &WriteRequest| {
            let response = write_at(&mut db, request, offset, 1000).await.unwrap();
            let mut reader = db.reader().notifications(offset - 1);
            let batches = read_notifications(&mut reader).await.unwrap().unwrap();
            let summaries: Vec<_> = batches.iter().map(summary).collect();
            assert_eq!(summaries.len(), 1, "offset {offset}");
            let (_, _, _, notifications) = summaries.into_iter().next().unwrap();
            (response, notifications)
        };

        // Two puts of a new key: the last one modified the record that the
        // first one created
        let request = puts(vec![put("k", "0"), put("k", "1")]);
        let (w0, notifications) = write(0, &request).await;
        let modified = NotificationType::KEY_MODIFIED;
        assert_eq!(
            notifications,
            [("k".into(), modified, version(&w0, 1), None)]
        );

        // A delete, then a put of the key: the put created a new record
        let request = WriteRequest {
            deletes: vec![DeleteRequest {
                op_index: 0,
                ..delete("k")
            }],
            puts: vec![ordered(1, put("k", "2"))],
            ..Default::default()
        };
        let (w1, notifications) = write(1, &request).await;
        assert_eq!(
            notifications,
            [("k".into(), created, version(&w1, 0), None)]
        );

        // A put of a new key, then its delete
        let request = WriteRequest {
            puts: vec![ordered(0, put("n", "0"))],
            deletes: vec![DeleteRequest {
                op_index: 1,
                ..delete("n")
            }],
            ..Default::default()
        };
        let (_, notifications) = write(2, &request).await;
        let deleted = NotificationType::KEY_DELETED;
        assert_eq!(notifications, [("n".into(), deleted, None, None)]);

        // A put of a key, then a range delete from it, and a put of another
        // key that the range covered
        let request = WriteRequest {
            puts: vec![ordered(0, put("r", "0")), ordered(2, put("r/1", "0"))],
            delete_ranges: vec![DeleteRangeRequest {
                op_index: 1,
                ..delete_range("r", "s")
            }],
            ..Default::default()
        };
        let (w3, notifications) = write(3, &request).await;
        let range_deleted = NotificationType::KEY_RANGE_DELETED;
        let expected = [
            ("r".into(), range_deleted, None, Some("s".into())),
            ("r/1".into(), created, version(&w3, 1), None),
        ];
        assert_eq!(notifications, expected);

        // A range delete, then a put of its start key
        let request = WriteRequest {
            delete_ranges: vec![DeleteRangeRequest {
                op_index: 0,
                ..delete_range("r", "s")
            }],
            puts: vec![ordered(1, put("r", "1"))],
            ..Default::default()
        };
        let (w4, notifications) = write(4, &request).await;
        assert_eq!(
            notifications,
            [("r".into(), created, version(&w4, 0), None)]
        );
        db.close().await.unwrap();
    })
    .await;
}

/// With the notifications disabled, a write records no batch, and a reader
/// fails.
#[compio::test]
async fn test_db_notifications_disabled() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        enable_notifications(&db, false);
        write(&mut db, &puts(vec![put("a", "0")]), 0).await.unwrap();
        assert!(notification_batch(&db, 0).await.is_none());
        let mut reader = db.reader().notifications(-1);
        let err = read_notifications(&mut reader).await.unwrap_err();
        assert!(matches!(err, DbError::NotificationsDisabled), "{err}");
        assert_eq!(err.to_string(), "notifications disabled");
        db.close().await.unwrap();
    })
    .await;
}

/// A wait ends when it is dropped, as Go's when its context is cancelled: the
/// reader waits again, and reads the batches once they are committed.
#[compio::test]
async fn test_db_notifications_cancel_wait() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "0")]), 0).await.unwrap();
        let mut reader = db.reader().notifications(4);
        assert!(poll_now(reader.wait()).is_pending());
        assert!(poll_now(reader.wait()).is_pending());

        for offset in 1..=5 {
            write_notification(&mut db, offset).await;
        }
        let batches = read_notifications(&mut reader).await.unwrap();
        assert_eq!(batches.as_deref().map(offsets), Some(vec![5]));
        db.close().await.unwrap();
    })
    .await;
}

/// A commit wakes the reader that found its batch missing, as Go's wakes one
/// between the check and the wait: the check and the wait of a reader are
/// one poll, which a commit can't come between.
#[compio::test]
async fn test_db_notifications_commit_before_waiter_parks() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "0")]), 0).await.unwrap();
        let mut reader = db.reader().notifications(0);
        let wakes = Arc::new(WakeCounter::default());
        let waker = Waker::from(Arc::clone(&wakes));
        let mut cx = Context::from_waker(&waker);
        {
            let mut wait = pin!(reader.wait());
            assert!(wait.as_mut().poll(&mut cx).is_pending());
            write(&mut db, &puts(vec![put("b", "0")]), 1).await.unwrap();
            assert_eq!(wakes.count(), 1);
            assert!(matches!(wait.poll(&mut cx), Poll::Ready(Ok(()))));
        }
        let batches = read_notifications(&mut reader).await.unwrap();
        assert_eq!(batches.as_deref().map(offsets), Some(vec![1]));
        db.close().await.unwrap();
    })
    .await;
}

/// Closing the database wakes the reader that waits, which fails, as Go's
/// close wakes one between the check and the wait. A reader whose batch is
/// committed fails too, once the database is closed.
#[compio::test]
async fn test_db_notifications_close_before_waiter_parks() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "0")]), 0).await.unwrap();
        let mut waiting = db.reader().notifications(0);
        let mut committed = db.reader().notifications(-1);
        let wakes = Arc::new(WakeCounter::default());
        let waker = Waker::from(Arc::clone(&wakes));
        let mut cx = Context::from_waker(&waker);
        let mut wait = pin!(waiting.wait());
        assert!(wait.as_mut().poll(&mut cx).is_pending());

        db.close().await.unwrap();
        assert_eq!(wakes.count(), 1);
        assert!(matches!(
            wait.poll(&mut cx),
            Poll::Ready(Err(DbError::Closed))
        ));
        let Poll::Ready(Err(err)) = poll_now(committed.wait()) else {
            panic!("a reader of a closed database doesn't fail");
        };
        assert!(matches!(err, DbError::Closed), "{err}");
        assert_eq!(err.to_string(), "the database is closed");
    })
    .await;
}

/// A database whose last entries are control requests, which have no
/// notification batch, waits for the batch after the last one it stores
/// once it is opened again.
#[compio::test]
async fn test_db_notifications_wait_after_control_only_tail_reopen() {
    let record_checksum = ControlRequest {
        value: RecordChecksumRequest::default().into(),
        ..Default::default()
    };
    let feature_enable = feature_enable(&[Feature::FEATURE_DB_CHECKSUM]);
    for request in [record_checksum, feature_enable] {
        simulate(async move |stores| {
            let mut db = stores.open(Encoder::Natural).await;
            write(&mut db, &puts(vec![put("a", "0")]), 0).await.unwrap();
            control_at(&mut db, &request, 1, 0).await.unwrap();
            db.close().await.unwrap();

            let mut db = stores.open(Encoder::Natural).await;
            let mut reader = db.reader().notifications(0);
            let read = read_notifications(&mut reader).await.unwrap();
            assert!(read.is_none(), "{request:?}");

            write(&mut db, &puts(vec![put("b", "1")]), 2).await.unwrap();
            let batches = read_notifications(&mut reader).await.unwrap();
            assert_eq!(batches.as_deref().map(offsets), Some(vec![2]));
            db.close().await.unwrap();
        })
        .await;
    }
}

/// A read returns at most 100 batches, and the reader then reads the ones
/// after them.
#[compio::test]
async fn test_db_notifications_read_batch_limit() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let limit = notifications::MAX_READ_BATCHES as i64;
        let total = limit + 50;
        for offset in 0..total {
            write(&mut db, &puts(vec![put("a", "v")]), offset)
                .await
                .unwrap();
        }

        let mut reader = db.reader().notifications(-1);
        let batches = read_notifications(&mut reader).await.unwrap();
        let expected: Vec<i64> = (0..limit).collect();
        assert_eq!(batches.as_deref().map(offsets), Some(expected));
        let rest = read_notifications(&mut reader).await.unwrap();
        let expected: Vec<i64> = (limit..total).collect();
        assert_eq!(rest.as_deref().map(offsets), Some(expected));
        db.close().await.unwrap();
    })
    .await;
}

/// A read from where no batch is retained waits for the next one: the leader
/// would read again at once a read that returns nothing, spinning until the
/// next write to the shard.
#[compio::test]
async fn test_db_notifications_wait_when_nothing_retained() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        // No batch was ever written. After i64::MAX, a reader starts from
        // i64::MIN
        for after in [-6, i64::MAX] {
            let mut reader = db.reader().notifications(after);
            let read = read_notifications(&mut reader).await.unwrap();
            assert!(read.is_none(), "{after}");
        }

        write_notification(&mut db, 0).await;
        write_notification(&mut db, 1).await;
        // A negative start offset reads from the first batch retained
        let mut reader = db.reader().notifications(-6);
        let batches = read_notifications(&mut reader).await.unwrap();
        assert_eq!(batches.as_deref().map(offsets), Some(vec![0, 1]));

        // Deletes every batch, without a trimmed offset, while the last
        // notification offset stays at 1
        let mut batch = db.reader.inner.kv.write_batch();
        batch
            .delete_range(&batch_key(0), &batch_key(i64::MAX))
            .unwrap();
        batch.commit().await.unwrap();
        db.reader.inner.notifications_tracker.records_deleted();
        for start in [-5, 0, 1] {
            let mut reader = db.reader().notifications(start - 1);
            let read = read_notifications(&mut reader).await.unwrap();
            assert!(read.is_none(), "{start}");
        }

        // A reader that waits past the deleted batches gets the next one
        let mut reader = db.reader().notifications(-1);
        assert!(read_notifications(&mut reader).await.unwrap().is_none());
        write_notification(&mut db, 2).await;
        let batches = read_notifications(&mut reader).await.unwrap();
        assert_eq!(batches.as_deref().map(offsets), Some(vec![2]));
        db.close().await.unwrap();
    })
    .await;
}

/// A range deletion notifies its start, with the end of the range, and no
/// version id.
#[compio::test]
async fn test_db_notifications_delete_range() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let request = puts(vec![put("a", "0"), put("b", "1"), put("c", "2")]);
        write_at(&mut db, &request, 0, 1000).await.unwrap();

        let t1 = 1001;
        let request = WriteRequest {
            delete_ranges: vec![delete_range("a", "c")],
            ..Default::default()
        };
        write_at(&mut db, &request, 1, t1).await.unwrap();
        let mut reader = db.reader().notifications(0);
        let batches = read_notifications(&mut reader).await.unwrap();
        let batches = batches.unwrap();
        let range_deleted = NotificationType::KEY_RANGE_DELETED;
        let notification = ("a".into(), range_deleted, None, Some("c".into()));
        assert_eq!(
            batches.iter().map(summary).collect::<Vec<_>>(),
            [(1, 1, t1, vec![notification])]
        );
        db.close().await.unwrap();
    })
    .await;
}

/// The notification batches are not storage entries. Without
/// `FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS`, a range deletion that covers
/// them rejects the write, where some are left. With it, a range of internal
/// keys deletes them.
#[compio::test]
async fn test_db_delete_range_notification_records() {
    let cases = [
        (Encoder::Natural, "__oxia/notifications/~"),
        (Encoder::Hierarchical, "__oxia/notifications//"),
    ];
    for (encoder, end) in cases {
        for enabled in [false, true] {
            simulate(async move |stores| {
                let name = format!("{encoder:?}, enabled: {enabled}");
                let mut db = stores.open(encoder).await;
                if enabled {
                    db.reader
                        .inner
                        .enable_feature(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS);
                }
                let keys = ["k0", "k1", "k2"];
                for (offset, key) in (0..).zip(keys) {
                    write(&mut db, &puts(vec![put(key, "v")]), offset)
                        .await
                        .unwrap();
                }

                let request = WriteRequest {
                    delete_ranges: vec![delete_range("__oxia/notifications/", end)],
                    ..Default::default()
                };
                let written = write(&mut db, &request, 3).await;
                if enabled {
                    let statuses = delete_range_statuses(&written.unwrap());
                    assert_eq!(statuses, [Status::OK], "{name}");
                    // Only the batch of the range deletion is left
                    assert_eq!(first_notification(&db).await, 3, "{name}");
                } else {
                    let err = written.unwrap_err();
                    let rejection = Rejection::InvalidSystemRecord { key: batch_key(0) };
                    let rejected =
                        matches!(&err, WriteFailure::Rejected(found) if *found == rejection);
                    assert!(rejected, "{name}: {err}");
                    assert_eq!(first_notification(&db).await, 0, "{name}");
                }
                for key in keys {
                    assert_eq!(status_of(&db, key).await, Status::OK, "{name}: {key}");
                }
                assert_eq!(commit_offset(&db).await, 3, "{name}");
                db.close().await.unwrap();
            })
            .await;
        }
    }
}

/// Each replica trims its notification batches when it wants. A range
/// deletion of them doesn't depend on which are left: its batch feeds the
/// checksum, which stays the same on every replica.
#[compio::test]
async fn test_db_delete_range_notification_records_checksum() {
    let cases = [
        (Encoder::Natural, "__oxia/notifications/~"),
        (Encoder::Hierarchical, "__oxia/notifications//"),
    ];
    for (encoder, end) in cases {
        simulate(async move |stores| {
            let mut replicas = Vec::new();
            for namespace in ["replica-0", "replica-1"] {
                let db = open(&stores.factory, namespace, 1, Some(encoder)).await;
                db.reader.inner.enable_feature(Feature::FEATURE_DB_CHECKSUM);
                db.reader
                    .inner
                    .enable_feature(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS);
                replicas.push(db);
            }
            for offset in 0..5 {
                let request = puts(vec![put(format!("k{offset}"), "v")]);
                for db in &mut replicas {
                    write_at(db, &request, offset, offset as u64).await.unwrap();
                }
            }

            // The second replica trims the oldest batches, as its trimmer does,
            // past the checksum
            let mut batch = replicas[1].reader.inner.kv.write_batch();
            batch.delete_range(&batch_key(0), &batch_key(3)).unwrap();
            batch.commit().await.unwrap();
            assert_eq!(
                replicas[0].checksum(),
                replicas[1].checksum(),
                "{encoder:?}"
            );

            let request = WriteRequest {
                delete_ranges: vec![delete_range("__oxia/notifications/", end)],
                ..Default::default()
            };
            for db in &mut replicas {
                write_at(db, &request, 5, 5).await.unwrap();
            }
            assert_eq!(
                replicas[0].checksum(),
                replicas[1].checksum(),
                "{encoder:?}"
            );
            for db in replicas {
                // Only the batch of the range deletion is left
                assert_eq!(first_notification(&db).await, 5, "{encoder:?}");
                db.close().await.unwrap();
            }
        })
        .await;
    }
}

/// With `FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS`, a range deletion that
/// covers both regular keys and internal keys gets INVALID_ARGUMENT, before it
/// deletes the internal keys of a record and before its notification: it would
/// delete the term, the features and the other internal keys with the regular
/// ones.
#[compio::test]
async fn test_db_delete_range_regular_and_internal_keys() {
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async move |stores| {
            let mut db = stores.open(encoder).await;
            db.reader
                .inner
                .enable_feature(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS);
            let indexed = PutRequest {
                secondary_indexes: vec![index("idx", "s")],
                ..put("a", "v")
            };
            write(&mut db, &puts(vec![indexed, put("b", "v")]), 0)
                .await
                .unwrap();

            let request = WriteRequest {
                delete_ranges: vec![delete_range("a", "__oxia/zzz")],
                ..Default::default()
            };
            let response = write(&mut db, &request, 1).await.unwrap();
            let statuses = delete_range_statuses(&response);
            assert_eq!(statuses, [Status::INVALID_ARGUMENT], "{encoder:?}");
            let entry = index_key_of(b"a", "idx", "s");
            assert!(key_exists(&db, &entry).await, "{encoder:?}");
            for key in ["a", "b"] {
                assert_eq!(status_of(&db, key).await, Status::OK, "{encoder:?}: {key}");
            }

            // No notification of the range
            let mut reader = db.reader().notifications(-1);
            let batches = read_notifications(&mut reader).await.unwrap();
            let batches = batches.unwrap();
            assert_eq!(batches.len(), 2, "{encoder:?}");
            assert!(batches[1].notifications.is_empty(), "{encoder:?}");
            db.close().await.unwrap();
        })
        .await;
    }
}

/// The notifications are for the clients, which never see the internal keys:
/// a write that creates, modifies or deletes internal keys records no
/// notification of them.
#[compio::test]
async fn test_db_notifications_internal_keys() {
    let requests = [
        (
            puts(vec![
                put("a", "v"),
                put("__oxia/x", "v"),
                put("__oxia/y", "v"),
            ]),
            NotificationType::KEY_CREATED,
        ),
        (
            puts(vec![put("a", "v"), put("__oxia/x", "v")]),
            NotificationType::KEY_MODIFIED,
        ),
        (
            WriteRequest {
                deletes: vec![delete("a"), delete("__oxia/x")],
                delete_ranges: vec![delete_range("__oxia/y", "__oxia/z")],
                ..Default::default()
            },
            NotificationType::KEY_DELETED,
        ),
    ];
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        for enabled in [false, true] {
            let stores = Stores::new(false);
            let name = format!("{encoder:?}, enabled: {enabled}");
            let mut db = stores.open(encoder).await;
            if enabled {
                db.reader
                    .inner
                    .enable_feature(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS);
            }
            for (offset, (request, kind)) in (0..).zip(&requests) {
                write(&mut db, request, offset).await.unwrap();
                let batch = notification_batch(&db, offset).await.unwrap();
                assert_eq!(notification_keys(&batch), ["a"], "{name}: {offset}");
                let notification = find_notification(&batch, "a").unwrap();
                assert_eq!(
                    notification.r#type.as_known(),
                    Some(*kind),
                    "{name}: {offset}"
                );
            }
            for key in ["__oxia/x", "__oxia/y"] {
                assert_eq!(
                    status_of(&db, key).await,
                    Status::KEY_NOT_FOUND,
                    "{name}: {key}"
                );
            }
            db.close().await.unwrap();
        }
    }
}

/// A range deletion from a regular key can reach the internal keys. Without
/// `FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS`, its notification then covers
/// them if the write applies, which depends on the notification batches that
/// the replica has not trimmed yet: the write is rejected where its scan
/// reads one, as they are not storage entries. With the feature, such a range
/// gets INVALID_ARGUMENT before its notification, whatever the batches. A
/// range without an end then stops before the internal keys, and its
/// notification keeps the empty end, which the clients read as all the keys
/// from the start on: what the range deletes.
#[compio::test]
async fn test_db_notifications_delete_range_internal_keys() {
    // The end of the range; whether, without the feature, its scan reads the
    // notification batches; whether, with it, the range covers both regular
    // and internal keys
    let cases = [
        (
            "hierarchical",
            Encoder::Hierarchical,
            "__oxia/zzz",
            false,
            true,
        ),
        (
            "hierarchical/records",
            Encoder::Hierarchical,
            "__oxia/zzz/zzz",
            true,
            true,
        ),
        (
            "hierarchical/no-end",
            Encoder::Hierarchical,
            "",
            false,
            false,
        ),
        ("natural", Encoder::Natural, "__oxia/m", false, true),
        (
            "natural/records",
            Encoder::Natural,
            "__oxia/zzz",
            true,
            true,
        ),
        ("natural/no-end", Encoder::Natural, "", true, false),
    ];
    for (name, encoder, end, reads_batches, mixed) in cases {
        for enabled in [false, true] {
            for trimmed in [false, true] {
                simulate(async move |stores| {
                    let name = format!("{name}, enabled: {enabled}, trimmed: {trimmed}");
                    let mut db = stores.open(encoder).await;
                    if enabled {
                        db.reader
                            .inner
                            .enable_feature(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS);
                    }
                    // "b/c" is on the second level of the hierarchical encoding
                    let request = puts(vec![put("a", "v"), put("b/c", "v")]);
                    write(&mut db, &request, 0).await.unwrap();
                    if trimmed {
                        // As the trimmer of the replica does, outside of the log
                        let mut batch = db.reader.inner.kv.write_batch();
                        batch
                            .delete_range(&batch_key(0), &batch_key(i64::MAX))
                            .unwrap();
                        batch.commit().await.unwrap();
                    }

                    let request = WriteRequest {
                        delete_ranges: vec![delete_range("a", end)],
                        ..Default::default()
                    };
                    let written = write(&mut db, &request, 1).await;
                    let batch = notification_batch(&db, 1).await;
                    if enabled && mixed {
                        let statuses = delete_range_statuses(&written.unwrap());
                        assert_eq!(statuses, [Status::INVALID_ARGUMENT], "{name}");
                        assert!(batch.unwrap().notifications.is_empty(), "{name}");
                    } else if !enabled && reads_batches && !trimmed {
                        let err = written.unwrap_err();
                        let rejected = matches!(
                            err,
                            WriteFailure::Rejected(Rejection::InvalidSystemRecord { .. })
                        );
                        assert!(rejected, "{name}: {err}");
                        assert!(batch.is_none(), "{name}");
                    } else {
                        let statuses = delete_range_statuses(&written.unwrap());
                        assert_eq!(statuses, [Status::OK], "{name}");
                        let range_deleted = NotificationType::KEY_RANGE_DELETED;
                        let notification = ("a".into(), range_deleted, None, Some(end.into()));
                        assert_eq!(summary(&batch.unwrap()).3, [notification], "{name}");
                    }
                    if enabled && !mixed {
                        // All the keys from the start on
                        assert!(list_all(&db).await.is_empty(), "{name}");
                    }
                    db.close().await.unwrap();
                })
                .await;
            }
        }
    }
}

#[compio::test]
async fn test_db_notifications_read_failure() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        for offset in 0..3 {
            let keys = (0..3000).map(|i| put(format!("k-{offset}-{i:04}"), "v"));
            write(&mut db, &puts(keys.collect()), offset).await.unwrap();
        }
        db.reader.inner.kv.flush().await.unwrap();
        write(&mut db, &puts(vec![put("a", "0")]), 3).await.unwrap();
        db.reader.inner.kv.flush().await.unwrap();
        db.close().await.unwrap();

        assert_read_failures(&stores, async |db| {
            let mut reader = db.reader().notifications(-1);
            let batches = read_notifications(&mut reader).await?.unwrap();
            Ok(batches.iter().map(|batch| batch.offset).collect::<Vec<_>>())
        })
        .await;
    })
    .await;
}
