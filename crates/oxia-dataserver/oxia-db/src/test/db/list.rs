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

#[compio::test]
async fn test_db_list_fails_when_scan_fails() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        set_left_child_filter(&mut db).await;
        for i in 0..300 {
            let key = format!("k-{i:03}");
            put_raw(&db, key.as_bytes(), &entry_of(&"v".repeat(100))).await;
        }
        db.reader.inner.kv.flush().await.unwrap();
        db.close().await.unwrap();

        let bytes = ListRequest::default().encode_to_vec();
        let view = ListRequestView::decode_view(&bytes).unwrap();
        assert_read_failures(&stores, async |db| {
            let it = db.reader.list_records(&view).await?;
            Ok(text(it.key()))
        })
        .await;
    })
    .await;
}

/// A list returns the keys from its start up to its end.
#[compio::test]
async fn test_db_list() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let request = puts(["a", "b", "c", "d", "e"].map(|key| put(key, key)).to_vec());
        let response = write(&mut db, &request, INVALID_OFFSET).await.unwrap();
        assert_eq!(response.puts.len(), 5);

        let cases: [(&str, &str, &[&str]); 3] = [
            ("a", "c", &["a", "b"]),
            ("a", "d", &["a", "b", "c"]),
            ("xyz", "zzz", &[]),
        ];
        for (start, end, keys) in cases {
            assert_eq!(
                list(&db, &list_range(start, end)).await,
                keys,
                "{start}..{end}"
            );
        }
        db.close().await.unwrap();
    })
    .await;
}

/// A list and a range scan leave out the internal keys, unless they ask for
/// them, and a get finds an internal key with EQUAL only.
#[compio::test]
async fn test_db_show_internal_keys() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let request = puts(vec![
            put("a", "a"),
            put("b", "b"),
            put("c", "c"),
            put("__oxia/a-test", "x"),
        ]);
        write(&mut db, &request, INVALID_OFFSET).await.unwrap();

        let request = list_range("a", "");
        assert_eq!(list(&db, &request).await, ["a", "b", "c"]);
        let request = ListRequest {
            include_internal_keys: true,
            ..request
        };
        // Then the other internal keys
        assert_eq!(
            list(&db, &request).await[..4],
            ["a", "b", "c", "__oxia/a-test"]
        );

        let request = scan_range("a", "");
        assert_eq!(keys_of(&range_scan(&db, &request).await), ["a", "b", "c"]);
        let request = RangeScanRequest {
            include_internal_keys: true,
            ..request
        };
        let keys = keys_of(&range_scan(&db, &request).await);
        assert_eq!(keys[..4], ["a", "b", "c", "__oxia/a-test"]);
        assert!(keys.len() > 4);

        for (key, comparison) in [
            ("c", KeyComparisonType::HIGHER),
            ("z", KeyComparisonType::CEILING),
        ] {
            let request = GetRequest {
                include_value: true,
                ..get_by(key, comparison)
            };
            let found = get(&db, &request).await.unwrap();
            assert_eq!(status(found.status), Status::KEY_NOT_FOUND, "{key}");
        }
        assert_eq!(status_of(&db, "__oxia/a-test").await, Status::OK);
        db.close().await.unwrap();
    })
    .await;
}

/// A range scan returns the records from its start up to its end.
#[compio::test]
async fn test_db_range_scan() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let request = puts(["a", "b", "c", "d", "e"].map(|key| put(key, key)).to_vec());
        let response = write(&mut db, &request, INVALID_OFFSET).await.unwrap();
        assert_eq!(response.puts.len(), 5);

        let cases: [(&str, &str, &[&str]); 3] = [
            ("a", "c", &["a", "b"]),
            ("a", "d", &["a", "b", "c"]),
            ("xyz", "zzz", &[]),
        ];
        for (start, end, keys) in cases {
            let records = range_scan(&db, &scan_range(start, end)).await;
            assert_eq!(keys_of(&records), keys, "{start}..{end}");
        }
        db.close().await.unwrap();
    })
    .await;
}

/// A range scan that leaves the values out returns the keys and the versions
/// of the records.
#[compio::test]
async fn test_db_range_scan_without_values() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let request = puts(vec![put("a", "0"), put("b", "1")]);
        write(&mut db, &request, INVALID_OFFSET).await.unwrap();

        let request = RangeScanRequest {
            include_values: Some(false),
            ..scan_range("a", "c")
        };
        let records = range_scan(&db, &request).await;
        assert_eq!(keys_of(&records), ["a", "b"]);
        for (version_id, record) in records.iter().enumerate() {
            assert_eq!(record.value, None);
            assert_eq!(record.version.version_id, version_id as i64);
        }
        db.close().await.unwrap();
    })
    .await;
}

/// A list and a range scan with an inclusive end also return the key at their
/// end. Go checks it through the public endpoint and the leader's indexes, in
/// their tests. Not in the Go tests of the database.
#[compio::test]
async fn test_db_list_and_range_scan_end_inclusive() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        enable_feature(&db, Feature::FEATURE_RANGE_END_INCLUSIVE);
        let request = puts(["a", "b", "c", "d"].map(|key| put(key, key)).to_vec());
        write(&mut db, &request, INVALID_OFFSET).await.unwrap();

        let request = ListRequest {
            end_inclusive: true,
            ..list_range("a", "c")
        };
        assert_eq!(list(&db, &request).await, ["a", "b", "c"]);
        let request = RangeScanRequest {
            end_inclusive: true,
            ..scan_range("a", "c")
        };
        assert_eq!(keys_of(&range_scan(&db, &request).await), ["a", "b", "c"]);
        db.close().await.unwrap();
    })
    .await;
}

/// A range scan returns the records as the store held them when it was made:
/// a write that commits while it runs changes nothing that it returns. Go's
/// reads of a split child count on it. Not in the Go tests.
#[compio::test]
async fn test_db_range_scan_reads_one_point_in_time() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let request = puts(["a", "b", "c"].map(|key| put(key, key)).to_vec());
        write(&mut db, &request, 0).await.unwrap();

        let bytes = scan_range("a", "z").encode_to_vec();
        let view = RangeScanRequestView::decode_view(&bytes).unwrap();
        let mut it = db.reader.scan_records(&view).await.unwrap();
        let request = WriteRequest {
            puts: vec![put("b", "new"), put("b2", "b2")],
            deletes: vec![delete("c")],
            ..Default::default()
        };
        write(&mut db, &request, 1).await.unwrap();

        let mut records = Vec::new();
        let mut record = GetResponse::default();
        while it.is_valid() {
            it.record(&mut record).unwrap();
            let key = text(record.key.as_deref().unwrap());
            records.push(format!("{key}={}", value_of(&record)));
            it.next().await.unwrap();
        }
        assert_eq!(records, ["a=a", "b=b", "c=c"]);
        drop(it);
        let records = range_scan(&db, &scan_range("a", "z")).await;
        assert_eq!(keys_of(&records), ["a", "b", "b2"]);
        db.close().await.unwrap();
    })
    .await;
}

/// A range scan fails when a read of the store fails, rather than end early:
/// its answer would miss the records after the failure. Go returns the
/// failure when the iterator closes. The simulated filesystem fails each of
/// the operations of the scan in turn, from a cache that is empty, on a table
/// of the records that the opening of the database doesn't read. Not in the Go
/// tests.
#[compio::test]
async fn test_db_range_scan_fails_when_read_fails() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        for key in ["a", "b", "c"] {
            put_raw(&db, key.as_bytes(), &entry_of(key)).await;
        }
        db.reader.inner.kv.flush().await.unwrap();
        flush_notification_batch(&mut db).await;
        db.close().await.unwrap();

        let bytes = scan_range("a", "z").encode_to_vec();
        let view = RangeScanRequestView::decode_view(&bytes).unwrap();
        let mut failures = 0;
        for n in 1.. {
            let db = open(&stores.cold_factory(), NAMESPACE, 1, None).await;
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let scanned = scan_keys(&db, &view).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            match scanned {
                Ok(keys) => assert_eq!(keys, ["a", "b", "c"], "{n}"),
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    failures += 1;
                }
            }
            db.close().await.unwrap();
            if !failed {
                break;
            }
        }
        assert!(failures > 0);
    })
    .await;
}

/// The notification batches are not entries: a range scan of the internal
/// keys returns them as they are stored, with the version of an empty entry.
#[compio::test]
async fn test_db_range_scan_returns_notifications_as_stored() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "v")]), 0).await.unwrap();

        let request = RangeScanRequest {
            include_internal_keys: true,
            ..scan_range("__oxia/notifications/", "__oxia/notifications0")
        };
        let records = range_scan(&db, &request).await;
        assert_eq!(records.len(), 1);
        let key = records[0].key.as_deref().unwrap();
        assert_eq!(records[0].value, stored_value(&db, key).await);
        assert_eq!(records[0].version.as_option(), Some(&Version::default()));
        db.close().await.unwrap();
    })
    .await;
}

/// A range scan returns as stored a record whose key starts as the keys of the
/// notification batches do, but without their slash: Go's scan matches them
/// that way, where its other reads match the slash too. Not in the Go tests.
#[compio::test]
async fn test_db_range_scan_matches_notifications_without_slash() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let key = "__oxia/notificationsx";
        write(&mut db, &puts(vec![put(key, "v")]), 0).await.unwrap();

        let request = RangeScanRequest {
            include_internal_keys: true,
            ..scan_range(key, "__oxia/notificationsy")
        };
        let records = range_scan(&db, &request).await;
        assert_eq!(keys_of(&records), [key]);
        let stored = stored_value(&db, key.as_bytes()).await.unwrap();
        assert_ne!(stored, b"v");
        assert_eq!(records[0].value, Some(stored));
        assert_eq!(records[0].version.as_option(), Some(&Version::default()));
        db.close().await.unwrap();
    })
    .await;
}

/// A range scan of a record that doesn't decode fails at the record.
#[compio::test]
async fn test_db_range_scan_fails_on_corrupted_record() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_raw(&db, b"a", &[0xff]).await;

        let bytes = scan_range("a", "b").encode_to_vec();
        let view = RangeScanRequestView::decode_view(&bytes).unwrap();
        let it = db.reader.scan_records(&view).await.unwrap();
        assert!(it.is_valid());
        let err = it.record(&mut GetResponse::default()).unwrap_err();
        drop(it);
        assert!(
            matches!(&err, DbError::CorruptedRecord { key, .. } if key == b"a"),
            "{err}"
        );
        db.close().await.unwrap();
    })
    .await;
}

/// Once the response has grown, the read of a record of a range scan allocates
/// nothing (D39), but for two records: the one with a client identity after
/// one without, as the response can't keep a buffer in a field that is unset,
/// and the one with a secondary index, whose view allocates the list of them.
/// A reused response says what a new one does. The steps are those of the
/// store's iterator, which `test_key_iter_allocations` counts. Not in the Go
/// tests.
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn test_db_range_scan_allocations() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let request = puts(vec![
            put("a", "0"),
            PutRequest {
                client_identity: Some(b"client".to_vec()),
                ..put("b", "1")
            },
            PutRequest {
                secondary_indexes: vec![index("idx", "s")],
                ..put("c", "2")
            },
            put("d", "3"),
        ]);
        write(&mut db, &request, 0).await.unwrap();

        let records = range_scan(&db, &scan_range("a", "e")).await;
        let bytes = scan_range("a", "e").encode_to_vec();
        let view = RangeScanRequestView::decode_view(&bytes).unwrap();
        let mut response = GetResponse::default();
        let mut counts = Vec::new();
        for _ in 0..2 {
            counts.clear();
            let mut it = db.reader.scan_records(&view).await.unwrap();
            for record in &records {
                let (n, read) = allocated_bytes(|| it.record(&mut response));
                read.unwrap();
                assert_eq!(&response, record);
                counts.push(n);
                it.next().await.unwrap();
            }
            assert!(!it.is_valid());
        }
        // The identity, of 6 bytes, and the list of the index views: a few
        // hundred bytes
        let allowed = [0..=0, 1..=8, 1..=256, 0..=0];
        assert!(
            counts.iter().zip(&allowed).all(|(n, r)| r.contains(n)),
            "{counts:?}"
        );

        // A prefix iterator reads a record with a lookup, into a buffer that
        // it keeps. Once that has grown, a record allocates what it does in a
        // range scan, and a key without a record nothing. The record after it,
        // "a", allocates its value again: KEY_NOT_FOUND unsets the value
        let mut it = db.reader.key_prefix_iterator(b"", b"").unwrap();
        let mut counts = Vec::new();
        for _ in 0..2 {
            counts.clear();
            for key in [b"a", b"b", b"c", b"d", b"x"] {
                let (n, read) =
                    allocated_bytes(|| poll_now(it.record(key, b"s", true, &mut response)));
                assert!(matches!(read, Poll::Ready(Ok(()))));
                counts.push(n);
            }
        }
        let allowed = [1..=8, 1..=8, 1..=256, 0..=0, 0..=0];
        assert!(
            counts.iter().zip(&allowed).all(|(n, r)| r.contains(n)),
            "{counts:?}"
        );
        drop(it);
        db.close().await.unwrap();
    })
    .await;
}

/// A prefix iterator moves over the keys with its prefix, and reads the record
/// of any key as a get with EQUAL finds it when the iterator was made, with the
/// keys of the entry of the index that points to it. Go reads them through the
/// gets and the scans of the indexes, in the leader's tests. Not in the Go
/// tests.
#[compio::test]
async fn test_db_key_prefix_iterator() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let request = puts(vec![
            put("a", "0"),
            put("p/1", "1"),
            put("p/2", "2"),
            put("q", "3"),
        ]);
        write(&mut db, &request, 0).await.unwrap();

        let mut it = db.reader.key_prefix_iterator(b"p/", b"").unwrap();
        assert!(!it.is_valid());
        assert!(it.seek_ge(b"p/").await.unwrap());
        assert_eq!(it.key(), b"p/1");
        assert!(it.next().await.unwrap());
        assert_eq!(it.key(), b"p/2");
        assert!(!it.next().await.unwrap());
        assert!(it.seek_lt(b"q").await.unwrap());
        assert_eq!(it.key(), b"p/2");
        assert!(it.prev().await.unwrap());
        assert_eq!(it.key(), b"p/1");
        assert!(!it.prev().await.unwrap());
        assert!(it.seek_ge(b"p/1").await.unwrap());

        let requests = [
            get_value("a"),
            get_by("q", KeyComparisonType::EQUAL),
            get_value("missing"),
        ];
        let mut expected = Vec::new();
        for request in &requests {
            expected.push(get(&db, request).await.unwrap());
        }
        let request = WriteRequest {
            puts: vec![put("a", "new"), put("missing", "4")],
            deletes: vec![delete("q")],
            ..Default::default()
        };
        write(&mut db, &request, 1).await.unwrap();

        let mut response = GetResponse::default();
        for (request, mut expected) in requests.iter().zip(expected) {
            // With the keys of the entry of the index, found or not
            expected.key = Some(request.key.to_vec());
            expected.secondary_index_key = Some(b"s".to_vec());
            it.record(&request.key, b"s", request.include_value, &mut response)
                .await
                .unwrap();
            assert_eq!(response, expected, "{request:?}");
        }
        assert_eq!(it.key(), b"p/1");
        drop(it);
        db.close().await.unwrap();
    })
    .await;
}

/// A record that the iterator fails to read fails, rather than be found
/// missing. Go makes the table of the record unreadable; the simulated
/// filesystem fails each of the operations of the read in turn, from a cache
/// that is empty, on a table of the record that the opening of the database
/// doesn't read.
#[compio::test]
async fn test_prefix_iterator_record_fails_on_read_error() {
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        put_raw(&db, b"a", &entry_of("v")).await;
        db.reader.inner.kv.flush().await.unwrap();
        flush_notification_batch(&mut db).await;
        db.close().await.unwrap();

        let mut failures = 0;
        for n in 1.. {
            let db = open(&stores.cold_factory(), NAMESPACE, 1, None).await;
            let mut it = db.reader.key_prefix_iterator(b"", b"").unwrap();
            let mut response = GetResponse::default();
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let read = it.record(b"a", b"s", true, &mut response).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            match read {
                Ok(()) => assert_eq!(value_of(&response), "v", "{n}"),
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    failures += 1;
                }
            }
            drop(it);
            db.close().await.unwrap();
            if !failed {
                break;
            }
        }
        assert!(failures > 0);
    })
    .await;
}
