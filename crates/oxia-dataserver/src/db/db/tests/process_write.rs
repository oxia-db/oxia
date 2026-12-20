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

/// A write whose commit fails leaves the database as it was: its commit
/// offset, its checksum and the version id of the next put, which the write
/// takes when it is applied again. Go fails each of the puts into the batch
/// too, which fail only past 4 GiB in roble. The simulated filesystem fails
/// each of the operations of the commit in turn, in the log of a store that
/// keeps one.
#[test]
fn test_db_process_write_fails_when_write_fails() {
    dst::test(|runtime| async move {
        let request = puts(vec![put("a", "v")]);
        let checksum = Feature::FEATURE_DB_CHECKSUM;
        // The checksum once the write is applied, with nothing failing
        let stores = Stores::new(runtime.clone(), false);
        let db = stores.open(Encoder::Natural).await;
        enable_features(&db, &[checksum], 0).await.unwrap();
        write(&db, &request, 1).await.unwrap();
        let applied = db.checksum();
        db.close().await.unwrap();

        let mut failures = 0;
        for n in 1.. {
            let stores = Stores::new(runtime.clone(), true);
            let db = stores.open(Encoder::Natural).await;
            enable_features(&db, &[checksum], 0).await.unwrap();
            let before = db.checksum();
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let written = write(&db, &request, 1).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            let errored = written.is_err();
            if let Err(err) = written {
                assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                assert_eq!(db.checksum(), before, "{n}");
                assert_eq!(db.read_commit_offset().await.unwrap(), 0, "{n}");
                assert!(!key_exists(&db, b"a").await, "{n}");
                let response = write(&db, &request, 1).await.unwrap();
                assert_eq!(put_results(&response), [(Status::OK, Some((0, 0)))], "{n}");
            }
            assert_eq!(db.checksum(), applied, "{n}");
            assert_eq!(db.read_commit_offset().await.unwrap(), 1, "{n}");
            db.close().await.unwrap();
            failures += usize::from(errored);
            if !failed {
                break;
            }
        }
        assert!(failures > 0);
    });
}

/// A rejected write is recorded as applied, with no effect: when its record
/// fails to commit, the write fails, rather than being rejected, and is
/// rejected when it is applied again. Go fails the put of the commit offset
/// into the batch too, which fails only past 4 GiB in roble. The simulated
/// filesystem fails each of the operations of the commit in turn, in the log
/// of a store that keeps one.
#[test]
fn test_db_process_write_fails_when_rejected_write_fails_to_be_recorded() {
    dst::test(|runtime| async move {
        // A sequential put without a partition key is rejected
        let no_partition = PutRequest {
            partition_key: None,
            ..sequential("a", &[1])
        };
        let request = puts(vec![no_partition]);
        let mut failures = 0;
        for n in 1.. {
            let stores = Stores::new(runtime.clone(), true);
            let db = stores.open(Encoder::Natural).await;
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let written = write(&db, &request, 0).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            let err = written.unwrap_err();
            let errored = !matches!(err, DbError::WriteRejected(_));
            if errored {
                assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                assert_eq!(
                    db.read_commit_offset().await.unwrap(),
                    INVALID_OFFSET,
                    "{n}"
                );
                let err = write(&db, &request, 0).await.unwrap_err();
                assert!(matches!(err, DbError::WriteRejected(_)), "{n}: {err}");
            }
            assert_eq!(db.read_commit_offset().await.unwrap(), 0, "{n}");
            db.close().await.unwrap();
            failures += usize::from(errored);
            if !failed {
                break;
            }
        }
        assert!(failures > 0);
    });
}

/// A range deletion that fails to read its range fails the write, which
/// deletes nothing. Go fails the scan, the read of a value and the release of
/// the scan, and the deletion of a key in the batch, which fails only past
/// 4 GiB in roble. The simulated filesystem fails each of the operations of the
/// write in turn, from a cache that is empty.
#[test]
fn test_db_process_write_delete_range_fails_when_storage_fails() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        for key in [b"a", b"b"] {
            put_raw(&db, key, &entry_of("")).await;
        }
        db.kv.flush().await.unwrap();
        flush_notification_batch(&db).await;
        db.close().await.unwrap();

        let request = WriteRequest {
            delete_ranges: vec![delete_range("a", "c")],
            ..Default::default()
        };
        let mut failures = 0;
        for n in 1.. {
            let db = Db::open(&stores.cold_factory(), NAMESPACE, 1, None)
                .await
                .unwrap();
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let written = write(&db, &request, 0).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            match written {
                Ok(_) => {
                    assert!(!failed, "{n}: the failure is ignored");
                    assert!(!key_exists(&db, b"a").await && !key_exists(&db, b"b").await);
                }
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    assert!(
                        key_exists(&db, b"a").await && key_exists(&db, b"b").await,
                        "{n}"
                    );
                    failures += 1;
                }
            }
            db.close().await.unwrap();
            if !failed {
                break;
            }
        }
        assert!(failures > 0);
    });
}

/// A put over a record keeps the fields of its entry that this version
/// doesn't know, which a newer version wrote, as Go does. Not in the Go tests.
#[test]
fn test_db_put_keeps_unknown_fields() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        // Field 99, a varint
        let unknown = [0x98, 0x06, 0x01];
        let mut entry = entry_of("v0");
        entry.extend_from_slice(&unknown);
        put_raw(&db, b"a", &entry).await;

        write(&db, &puts(vec![put("a", "v1")]), 0).await.unwrap();
        let stored = stored_value(&db, b"a").await.unwrap();
        assert!(stored.ends_with(&unknown), "{}", stored.escape_ascii());
        assert_eq!(
            StorageEntry::decode_from_slice(&stored).unwrap().value,
            b"v1"
        );
        db.close().await.unwrap();
    });
}

/// A response that is used again says what the write did, as a new one does:
/// the caller keeps one for its writes (D39). Not in the Go tests.
#[test]
fn test_db_process_write_reuses_response() {
    let identity = PutRequest {
        client_identity: Some(b"client".to_vec()),
        session_id: Some(5),
        ..put("a", "v")
    };
    let requests = [
        WriteRequest {
            puts: vec![identity, sequential("s", &[1])],
            deletes: vec![delete("x")],
            delete_ranges: vec![delete_range("m", "n")],
            ..Default::default()
        },
        // A put that fails where a put had a version, and a put without the
        // client identity of the one before
        puts(vec![
            PutRequest {
                expected_version_id: Some(99),
                ..put("a", "v")
            },
            put("b", "v"),
        ]),
        // Fewer operations
        puts(vec![sequential("s", &[1])]),
        // A plain put where a sequential one had its key
        puts(vec![put("c", "v")]),
    ];
    simulate(async move |stores| {
        let open = async |namespace| {
            Db::open(&stores.factory, namespace, 1, Some(Encoder::Natural))
                .await
                .unwrap()
        };
        let (fresh, reused) = (open("fresh").await, open("reused").await);
        let mut response = WriteResponse::default();
        for (offset, request) in (0..).zip(&requests) {
            let expected = write(&fresh, request, offset).await.unwrap();
            let bytes = request.encode_to_vec();
            let view = WriteRequestView::decode_view(&bytes).unwrap();
            reused
                .process_write(view, offset, 0, &mut NoOpCallback, &mut response)
                .await
                .unwrap();
            assert_eq!(response, expected, "{offset}");
        }
        fresh.close().await.unwrap();
        reused.close().await.unwrap();
    });
}

/// A write that fails says nothing in its response, as Go returns none: not
/// what its operations before the failure did, which isn't committed, nor
/// what an earlier write said in the same response (D39). Not in the Go
/// tests.
#[test]
fn test_db_process_write_failure_clears_response() {
    dst::test(|runtime| async move {
        let earlier = puts(vec![put("a", "v"), put("b", "v")]);
        let cases = [
            (
                // Without FEATURE_SEQUENCE_KEY_VALIDATION, a sequential put
                // without a partition key rejects the request
                "rejected",
                puts(vec![
                    put("c", "v"),
                    PutRequest {
                        partition_key: None,
                        ..sequential("s", &[1])
                    },
                ]),
                1,
            ),
            // The put of a record that doesn't decode fails the request
            ("failed", puts(vec![put("c", "v"), put("x", "v")]), 0),
        ];
        for (name, request, commit_offset) in cases {
            let stores = Stores::new(runtime.clone(), false);
            let db = stores.open(Encoder::Natural).await;
            put_raw(&db, b"x", &[0x08, 0x01]).await;
            let mut response = WriteResponse::default();
            for (offset, request) in [(0, &earlier), (1, &request)] {
                let bytes = request.encode_to_vec();
                let view = WriteRequestView::decode_view(&bytes).unwrap();
                let written = db
                    .process_write(view, offset, 0, &mut NoOpCallback, &mut response)
                    .await;
                assert_eq!(written.is_err(), offset == 1, "{name}: {offset}");
            }
            assert_eq!(response, WriteResponse::default(), "{name}");
            assert!(!key_exists(&db, b"c").await, "{name}");
            assert_eq!(
                db.read_commit_offset().await.unwrap(),
                commit_offset,
                "{name}"
            );
            db.close().await.unwrap();
        }
    });
}

/// Once its buffers and its response have grown, a write allocates nothing of
/// its own (D39): as many bytes as the same reads and writes of a batch of
/// the store, in the same order, with the same bytes, which allocate. Not in
/// the Go tests.
#[test]
#[cfg(not(target_env = "msvc"))]
#[cfg_attr(compio_sim, ignore = "sim: asserts what varies across seeds")]
fn test_db_process_write_allocations() {
    // A put over a record, a sequential put, a deletion, and a range deletion
    // of a key
    let request = |n: u32| WriteRequest {
        puts: vec![put("a", "v"), sequential("s", &[1])],
        deletes: vec![delete(&format!("b{n}"))],
        delete_ranges: vec![delete_range(&format!("c{n}"), &format!("c{n}~"))],
        ..Default::default()
    };
    simulate(async move |stores| {
        let setup = puts(
            ["a", "b1", "b2", "c1/x", "c2/x"]
                .map(|key| put(key, "v"))
                .to_vec(),
        );
        let mut response = WriteResponse::default();
        let mut dbs = Vec::new();
        for namespace in ["db", "raw"] {
            let db = Db::open(&stores.factory, namespace, 1, Some(Encoder::Natural))
                .await
                .unwrap();
            enable_features(&db, &[Feature::FEATURE_DB_CHECKSUM], 0)
                .await
                .unwrap();
            write(&db, &setup, 1).await.unwrap();
            let bytes = request(1).encode_to_vec();
            let view = WriteRequestView::decode_view(&bytes).unwrap();
            db.process_write(view, 2, 0, &mut NoOpCallback, &mut response)
                .await
                .unwrap();
            dbs.push(db);
        }
        let [db, raw] = <[Db<SimFs>; 2]>::try_from(dbs).unwrap();
        // A waiter of the sequence, which holds its last key, in a buffer that
        // the write reuses
        let mut waiter = db.get_sequence_updates(b"s").await.unwrap();

        let bytes = request(2).encode_to_vec();
        let view = WriteRequestView::decode_view(&bytes).unwrap();
        let (n, poll) = allocated_bytes(|| {
            poll_now(db.process_write(view, 3, 0, &mut NoOpCallback, &mut response))
        });
        assert!(matches!(poll, Poll::Ready(Ok(()))));

        // What the write put, as it stored it
        let sequence_key = seq_key("s", &[2]);
        assert_eq!(receive_now(&mut waiter), received(&sequence_key));
        let sequence_end = seq_key("s", &[u64::MAX]);
        let notifications_key = batch_key(3);
        let keys: [&[u8]; 6] = [
            b"a",
            sequence_key.as_bytes(),
            COMMIT_OFFSET_KEY,
            LAST_VERSION_ID_KEY,
            &notifications_key,
            CHECKSUM_KEY,
        ];
        let mut values = Vec::new();
        for key in keys {
            values.push(stored_value(&db, key).await.unwrap());
        }
        let raw_write = async || -> Result<(), DbError> {
            let put = |batch: &mut WriteBatch<'_, SimFs>, i: usize| {
                let value: &[u8] = &values[i];
                batch.put_with(keys[i], value.len(), |buf| buf.copy_from_slice(value))
            };
            let mut batch = raw.kv.write_batch();
            batch.get(b"a").await?;
            put(&mut batch, 0)?;
            batch.find_lower(sequence_end.as_bytes()).await?;
            put(&mut batch, 1)?;
            batch.get(b"b2").await?;
            batch.delete(b"b2")?;
            let mut it = batch.range_scan(b"c2", b"c2~").await?;
            while it.is_valid() {
                it.next().await?;
            }
            batch.delete(b"c2/x")?;
            for i in 2..4 {
                put(&mut batch, i)?;
            }
            // The notification batch is encoded into a buffer of its own
            batch.put(keys[4], &values[4])?;
            let _ = batch.checksum(Checksum(0));
            put(&mut batch, 5)?;
            batch.commit().await
        };
        let (raw_n, poll) = allocated_bytes(|| poll_now(raw_write()));
        assert!(matches!(poll, Poll::Ready(Ok(()))));
        assert_eq!(n, raw_n);
        db.close().await.unwrap();
        raw.close().await.unwrap();
    });
}

/// A write logs each operation that it applies, at the debug level, with Go's
/// messages: a put with the version it gives the record, a deletion, and a
/// range deletion.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: logs captured on the test thread")]
fn test_db_process_write_logs_operations_at_debug_level() {
    // tracing caches, for each log, whether a subscriber wants it. While only
    // one subscriber is registered, a log that first runs on the thread of
    // another test asks that thread's, which wants none: the log would stay
    // off here too. With a second one, each log asks the subscriber of its
    // thread, each time it runs.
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
    let request = WriteRequest {
        puts: vec![
            PutRequest {
                session_id: Some(5),
                client_identity: Some(b"client".to_vec()),
                ..put("a", "v")
            },
            put("b", "v"),
        ],
        deletes: vec![delete("a")],
        delete_ranges: vec![delete_range("b", "c")],
        ..Default::default()
    };
    tracing::subscriber::with_default(subscriber, || {
        simulate(async move |stores| {
            let db = stores.open(Encoder::Natural).await;
            write(&db, &request, 0).await.unwrap();
            db.close().await.unwrap();
        });
    });
    let text = logs.text();
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.contains(" oxia_dataserver::db: "))
        .collect();
    assert_eq!(
        lines,
        [
            "DEBUG oxia_dataserver::db: Applied put operation key=a version_id=0 \
             modifications_count=0 created_timestamp=0 modified_timestamp=0 session_id=5 \
             client_identity=client",
            "DEBUG oxia_dataserver::db: Applied put operation key=b version_id=1 \
             modifications_count=0 created_timestamp=0 modified_timestamp=0",
            "DEBUG oxia_dataserver::db: Applied delete operation key=a",
            "DEBUG oxia_dataserver::db: Applied delete range operation key_start=b key_end=c",
        ],
        "{text}"
    );
}
