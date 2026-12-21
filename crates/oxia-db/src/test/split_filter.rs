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

use oxia_key::compare::Encoder;
use oxia_key::url::path_escape;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRequest, Notification, NotificationEntry, NotificationType, PutRequest, SecondaryIndex,
    WriteRequest,
};
use oxia_proto::proto::StorageEntry;
use oxia_proto::replication::Feature;
use oxia_rt::Runtime;
use roble::sim::SimFs;

use super::*;
use crate::Db;
use crate::tests::{
    Logs, Stores, batch_key, key_exists, notification_batch, notification_keys, put_raw, simulate,
};

#[test]
fn test_filter_db_for_split_user_keys() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let (left, right) = split_ranges();
        let left_key = key_in_range("key-{}", &left);
        let right_key = key_in_range("key-{}", &right);
        put_storage_entry(&db, &left_key, None).await;
        put_storage_entry(&db, &right_key, None).await;

        filter_db_for_split(db.raw_kv(), &left).await.unwrap();

        assert!(key_exists(&db, left_key.as_bytes()).await);
        assert!(!key_exists(&db, right_key.as_bytes()).await);
        db.close().await.unwrap();
    });
}

#[test]
fn test_filter_db_for_split_partition_key() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let (left, _) = split_ranges();
        let left_pk = key_in_range("pk-{}", &left);
        put_storage_entry(&db, "some-key", Some(&left_pk)).await;

        filter_db_for_split(db.raw_kv(), &left).await.unwrap();

        assert!(key_exists(&db, b"some-key").await);
        db.close().await.unwrap();
    });
}

#[test]
fn test_filter_db_for_split_empty_partition_key() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let empty_hash = xxh332(b"");
        let matching = range(empty_hash, empty_hash);
        let key = (0..1000)
            .map(|i| format!("empty-pk-key-{i}"))
            .find(|key| xxh332(key.as_bytes()) != empty_hash)
            .unwrap();
        put_storage_entry(&db, &key, Some("")).await;

        filter_db_for_split(db.raw_kv(), &matching).await.unwrap();

        assert!(key_exists(&db, key.as_bytes()).await);
        db.close().await.unwrap();
    });
}

#[test]
fn test_filter_db_for_split_metadata_keys() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let (left, _) = split_ranges();
        let feature_flag = b"__oxia/features/0000000001";
        let kept: [&[u8]; 5] = [
            COMMIT_OFFSET_KEY,
            LAST_VERSION_ID_KEY,
            feature_flag,
            TERM_KEY,
            TERM_OPTIONS_KEY,
        ];
        for key in kept {
            put_raw(&db, key, b"1").await;
        }
        put_raw(&db, CHECKSUM_KEY, b"999").await;
        assert_eq!(Feature::FEATURE_DB_CHECKSUM as i32, 1);

        filter_db_for_split(db.raw_kv(), &left).await.unwrap();

        for key in kept {
            assert!(key_exists(&db, key).await, "{}", key.escape_ascii());
        }
        assert!(!key_exists(&db, CHECKSUM_KEY).await);
        db.close().await.unwrap();
    });
}

#[test]
fn test_filter_db_for_split_notifications() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let (left, right) = split_ranges();
        let left_key = key_in_range("nk-{}", &left);
        let right_key = key_in_range("nk-{}", &right);
        put_notification_batch(&db, 0, &[&left_key]).await;
        put_notification_batch(&db, 1, &[&right_key]).await;
        put_notification_batch(&db, 2, &[&left_key, &right_key]).await;

        filter_db_for_split(db.raw_kv(), &left).await.unwrap();

        let nb0 = notification_batch(&db, 0).await.unwrap();
        assert_eq!(notification_keys(&nb0), vec![left_key.clone()]);
        assert!(notification_batch(&db, 1).await.is_none());
        let nb2 = notification_batch(&db, 2).await.unwrap();
        assert_eq!(notification_keys(&nb2), vec![left_key]);
        db.close().await.unwrap();
    });
}

#[test]
fn test_filter_db_for_split_session_keys() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let (left, right) = split_ranges();
        let session_meta_key = format!("__oxia/session/{:016x}", 1);
        put_raw(&db, session_meta_key.as_bytes(), b"{\"timeout_ms\":5000}").await;
        let left_key = key_in_range("sess-key-{}", &left);
        let right_key = key_in_range("sess-key-{}", &right);
        let left_shadow = shadow_key(1, &left_key);
        let right_shadow = shadow_key(1, &right_key);
        put_raw(&db, &left_shadow, b"").await;
        put_raw(&db, &right_shadow, b"").await;
        for key in [&left_key, &right_key] {
            let entry = StorageEntry {
                value: b"v".to_vec(),
                session_id: Some(1),
                ..StorageEntry::default()
            };
            put_record(&db, key, &entry).await;
        }

        filter_db_for_split(db.raw_kv(), &left).await.unwrap();

        assert!(key_exists(&db, session_meta_key.as_bytes()).await);
        assert!(key_exists(&db, &left_shadow).await);
        assert!(!key_exists(&db, &right_shadow).await);
        db.close().await.unwrap();
    });
}

#[test]
fn test_filter_db_for_split_secondary_index_keys() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let (left, right) = split_ranges();
        let left_primary = key_in_range("pri-{}", &left);
        let right_primary = key_in_range("pri-{}", &right);
        let left_idx = index_entry_key("myidx", b"sec1", &left_primary);
        let right_idx = index_entry_key("myidx", b"sec2", &right_primary);
        put_raw(&db, &left_idx, b"").await;
        put_raw(&db, &right_idx, b"").await;
        put_record(&db, &left_primary, &indexed(&[("myidx", b"sec1")])).await;
        put_record(&db, &right_primary, &indexed(&[("myidx", b"sec2")])).await;

        filter_db_for_split(db.raw_kv(), &left).await.unwrap();

        assert!(key_exists(&db, &left_idx).await);
        assert!(!key_exists(&db, &right_idx).await);
        db.close().await.unwrap();
    });
}

#[test]
fn test_filter_db_for_split_secondary_index_keys_with_separator() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let (left, right) = split_ranges();
        let left_primary = key_in_range("pri-{}", &left);
        let right_primary = key_in_range("pri-{}", &right);
        // The secondary key is as the client gave it: empty, or with the
        // separator. The key of the record still places the entry
        let mut sneaky = b"sec\x01".to_vec();
        path_escape(right_primary.as_bytes(), &mut sneaky);
        let left_sneaky = index_entry_key("myidx", &sneaky, &left_primary);
        let right_sneaky = index_entry_key("myidx", &sneaky, &right_primary);
        let left_empty = index_entry_key("myidx", b"", &left_primary);
        let right_empty = index_entry_key("myidx", b"", &right_primary);
        for key in [&left_sneaky, &right_sneaky, &left_empty, &right_empty] {
            put_raw(&db, key, b"").await;
        }
        for key in [&left_primary, &right_primary] {
            put_record(&db, key, &indexed(&[("myidx", &sneaky), ("myidx", b"")])).await;
        }

        filter_db_for_split(db.raw_kv(), &left).await.unwrap();

        assert!(key_exists(&db, &left_sneaky).await);
        assert!(!key_exists(&db, &right_sneaky).await);
        assert!(key_exists(&db, &left_empty).await);
        assert!(!key_exists(&db, &right_empty).await);
        db.close().await.unwrap();
    });
}

/// A record written with a partition key is placed by it, with its index
/// entries and its shadow key, while its notification, which doesn't carry the
/// partition key, is placed by the hash of its key.
#[test]
fn test_filter_db_for_split_partitioned_record_internal_keys() {
    Runtime::block_on_compio(|runtime| async move {
        let (left, right) = split_ranges();
        let partition_key = key_in_range("pk-{}", &left);
        let session_id = 5;
        let records: Vec<String> = (0..20)
            .map(|i| format!("{partition_key}/rec-{i:06}"))
            .collect();
        let (hashing_left, hashing_right): (Vec<_>, Vec<_>) = records
            .iter()
            .cloned()
            .partition(|key| is_hash_in_range(xxh332(key.as_bytes()), &left));
        assert!(!hashing_left.is_empty());
        assert!(!hashing_right.is_empty());

        for (hash_range, keeps, hashing) in [
            (&left, true, &hashing_left),
            (&right, false, &hashing_right),
        ] {
            let stores = Stores::new(runtime.clone(), false);
            let db = stores.open(Encoder::Hierarchical).await;
            for key in &records {
                let entry = StorageEntry {
                    value: b"v".to_vec(),
                    session_id: Some(session_id),
                    partition_key: Some(partition_key.as_bytes().to_vec()),
                    secondary_indexes: vec![index("pk", partition_key.as_bytes())],
                    ..StorageEntry::default()
                };
                put_record(&db, key, &entry).await;
                put_raw(
                    &db,
                    &index_entry_key("pk", partition_key.as_bytes(), key),
                    b"",
                )
                .await;
                put_raw(&db, &shadow_key(session_id, key), b"").await;
            }
            let keys: Vec<&str> = records.iter().map(String::as_str).collect();
            put_notification_batch(&db, 0, &keys).await;

            filter_db_for_split(db.raw_kv(), hash_range).await.unwrap();

            for record in &records {
                let index_key = index_entry_key("pk", partition_key.as_bytes(), record);
                let shadow = shadow_key(session_id, record);
                for key in [record.as_bytes(), &index_key, &shadow] {
                    assert_eq!(key_exists(&db, key).await, keeps, "{}", key.escape_ascii());
                }
            }
            let mut kept = notification_keys(&notification_batch(&db, 0).await.unwrap());
            kept.sort();
            let mut expected = hashing.clone();
            expected.sort();
            assert_eq!(kept, expected);
            db.close().await.unwrap();
        }
    })
    .expect("compio starts");
}

#[test]
fn test_filter_db_for_split_dangling_internal_keys() {
    Runtime::block_on_compio(|runtime| async move {
        let (left, right) = split_ranges();
        let idx_key = index_entry_key("myidx", b"sec", "missing");
        let shadow = shadow_key(1, "missing");
        for hash_range in [&left, &right] {
            let stores = Stores::new(runtime.clone(), false);
            let db = stores.open(Encoder::Hierarchical).await;
            put_raw(&db, &idx_key, b"").await;
            put_raw(&db, &shadow, b"").await;

            filter_db_for_split(db.raw_kv(), hash_range).await.unwrap();

            assert!(key_exists(&db, &idx_key).await);
            assert!(key_exists(&db, &shadow).await);
            db.close().await.unwrap();
        }
    })
    .expect("compio starts");
}

#[test]
fn test_filter_write_request_for_split_puts() {
    let (left, right) = split_ranges();
    let left_key = key_in_range("wr-key-{}", &left);
    let right_key = key_in_range("wr-key-{}", &right);
    let request = WriteRequest {
        puts: vec![put_of(&left_key, None), put_of(&right_key, None)],
        ..WriteRequest::default()
    };
    let filtered = filter(&request, &left).unwrap();
    assert_eq!(put_keys(&filtered), vec![left_key]);
}

#[test]
fn test_filter_write_request_for_split_partition_key() {
    let (left, _) = split_ranges();
    let left_pk = key_in_range("wrpk-{}", &left);
    let request = WriteRequest {
        puts: vec![put_of("any-key", Some(&left_pk))],
        ..WriteRequest::default()
    };
    let filtered = filter(&request, &left).unwrap();
    assert_eq!(filtered.puts.len(), 1);
}

#[test]
fn test_filter_write_request_for_split_empty_partition_key() {
    let empty_hash = xxh332(b"");
    let request = WriteRequest {
        puts: vec![put_of("key", Some(""))],
        ..WriteRequest::default()
    };
    let filtered = filter(&request, &range(empty_hash, empty_hash)).unwrap();
    assert_eq!(filtered.puts.len(), 1);
    assert!(filter(&request, &range(empty_hash ^ 1, empty_hash ^ 1)).is_none());
}

#[test]
fn test_filter_write_request_for_split_deletes() {
    let (left, right) = split_ranges();
    let left_key = key_in_range("del-key-{}", &left);
    let right_key = key_in_range("del-key-{}", &right);
    let request = WriteRequest {
        deletes: vec![delete_of(&left_key, None), delete_of(&right_key, None)],
        ..WriteRequest::default()
    };
    // Kept for every child: a deletion of a key that the child doesn't hold
    // does nothing, while dropping it could resurrect a record
    let filtered = filter(&request, &left).unwrap();
    assert_eq!(delete_keys(&filtered), vec![left_key, right_key]);
}

#[test]
fn test_filter_write_request_for_split_deletes_with_partition_key() {
    let (left, right) = split_ranges();
    let left_pk = key_in_range("delete-pk-{}", &left);
    let right_pk = key_in_range("delete-pk-{}", &right);
    let request = WriteRequest {
        deletes: vec![
            delete_of("left", Some(&left_pk)),
            delete_of("right", Some(&right_pk)),
        ],
        ..WriteRequest::default()
    };
    let filtered = filter(&request, &left).unwrap();
    assert_eq!(delete_keys(&filtered), vec!["left".to_owned()]);
}

#[test]
fn test_filter_write_request_for_split_delete_with_empty_partition_key() {
    let empty_hash = xxh332(b"");
    let request = WriteRequest {
        deletes: vec![delete_of("key", Some(""))],
        ..WriteRequest::default()
    };
    let filtered = filter(&request, &range(empty_hash, empty_hash)).unwrap();
    assert_eq!(filtered.deletes.len(), 1);
    assert!(filter(&request, &range(empty_hash ^ 1, empty_hash ^ 1)).is_none());
}

#[test]
fn test_filter_write_request_for_split_delete_kept_for_partition_keyed_record() {
    let (left, right) = split_ranges();
    let left_pk = key_in_range("pk-{}", &left);
    let outside_key = key_in_range("outside-{}", &right);
    let request = WriteRequest {
        puts: vec![put_of(&outside_key, Some(&left_pk))],
        deletes: vec![delete_of(&outside_key, Some(&left_pk))],
        ..WriteRequest::default()
    };
    let filtered = filter(&request, &left).unwrap();
    assert_eq!(filtered.puts.len(), 1);
    assert_eq!(delete_keys(&filtered), vec![outside_key]);
}

/// A put of the key of a session is kept by both children: the session can
/// own records in both.
#[test]
fn test_filter_write_request_for_split_session_metadata() {
    let (left, right) = split_ranges();
    let request = WriteRequest {
        puts: vec![put_of(&format!("__oxia/session/{:016x}", 5), None)],
        ..WriteRequest::default()
    };
    for hash_range in [&left, &right] {
        assert_eq!(filter(&request, hash_range).unwrap().puts.len(), 1);
    }
}

#[test]
fn test_filter_write_request_for_split_all_filtered() {
    let (left, right) = split_ranges();
    let right_key = key_in_range("x-key-{}", &right);
    let request = WriteRequest {
        puts: vec![put_of(&right_key, None)],
        ..WriteRequest::default()
    };
    assert!(filter(&request, &left).is_none());
}

#[test]
fn test_filter_write_request_for_split_nil() {
    let (left, _) = split_ranges();
    assert!(filter(&WriteRequest::default(), &left).is_none());
}

/// With chunks of 7 operations, the filter commits many times while it scans,
/// which reads the store as it was when it started.
#[test]
fn test_filter_db_for_split_chunked_commits() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let (left, _) = split_ranges();
        let keys: Vec<String> = (0..200).map(|i| format!("chunked-key-{i:04}")).collect();
        for key in &keys {
            put_storage_entry(&db, key, None).await;
        }
        let in_range = |key: &str| is_hash_in_range(xxh332(key.as_bytes()), &left);
        let in_key = keys.iter().find(|key| in_range(key)).unwrap();
        let out_key = keys.iter().find(|key| !in_range(key)).unwrap();
        put_notification_batch(&db, 0, &[in_key, out_key]).await;
        put_notification_batch(&db, 1, &[out_key]).await;

        filter_in_chunks(db.raw_kv(), &left, 7, 1 << 20)
            .await
            .unwrap();

        let mut deleted = 0;
        for key in &keys {
            assert_eq!(
                key_exists(&db, key.as_bytes()).await,
                in_range(key),
                "{key}"
            );
            deleted += usize::from(!in_range(key));
        }
        assert!(deleted > 3 * 7);
        assert!(notification_batch(&db, 1).await.is_none());
        let nb = notification_batch(&db, 0).await.unwrap();
        assert_eq!(notification_keys(&nb), vec![in_key.clone()]);
        db.close().await.unwrap();
    });
}

/// A filter whose read of the store fails fails, and commits none of its
/// changes, as they fit in one chunk.
#[test]
fn test_filter_db_for_split_read_failure() {
    Runtime::block_on_compio(|runtime| async move {
        let mut failures = 0;
        for n in 1..=30 {
            let stores = Stores::new(runtime.clone(), false);
            let (left, right) = split_ranges();
            let other_key = key_in_range("other-{}", &right);
            let db = stores.open(Encoder::Hierarchical).await;
            for prefix in ["a", "b"] {
                for i in 0..10 {
                    put_storage_entry(&db, &format!("{prefix}-{i}"), None).await;
                }
                db.raw_kv().flush().await.unwrap();
            }
            put_storage_entry(&db, &other_key, None).await;
            db.close().await.unwrap();

            let cold = cold_db(&stores).await;
            stores.fs.fail_at(n);
            let result = filter_db_for_split(cold.raw_kv(), &left).await;
            stores.fs.stop_failing();
            let failed = result.is_err();
            if failed {
                assert!(key_exists(&cold, other_key.as_bytes()).await);
            }
            cold.close().await.unwrap();
            failures += usize::from(failed);
        }
        assert!(failures > 0, "no read failed");
    })
    .expect("compio starts");
}

#[test]
fn test_filter_db_for_split_keeps_unknown_internal_keys() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        put_raw(&db, b"__oxia/unknown", b"v").await;
        let (left, _) = split_ranges();

        filter_db_for_split(db.raw_kv(), &left).await.unwrap();

        assert!(key_exists(&db, b"__oxia/unknown").await);
        db.close().await.unwrap();
    });
}

/// A record whose entry can't be read is placed by the hash of its key.
#[test]
fn test_filter_db_for_split_places_unreadable_record_by_key() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let (left, right) = split_ranges();
        let kept_key = key_in_range("kept-{}", &left);
        let other_key = key_in_range("other-{}", &right);
        put_raw(&db, kept_key.as_bytes(), &[0xff]).await;
        put_raw(&db, other_key.as_bytes(), &[0xff]).await;

        filter_db_for_split(db.raw_kv(), &left).await.unwrap();

        assert!(key_exists(&db, kept_key.as_bytes()).await);
        assert!(!key_exists(&db, other_key.as_bytes()).await);
        db.close().await.unwrap();
    });
}

#[test]
fn test_filter_db_for_split_fails_on_corrupted_notification_batch() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        put_raw(&db, &batch_key(0), &[0xff]).await;
        let (left, _) = split_ranges();

        let err = filter_db_for_split(db.raw_kv(), &left).await.unwrap_err();
        assert!(
            matches!(&err, DbError::CorruptedRecord { key, .. } if *key == batch_key(0)),
            "{err}"
        );
        db.close().await.unwrap();
    });
}

/// A filter that fails to commit fails, and commits none of its changes, as
/// they fit in one chunk.
#[test]
fn test_filter_db_for_split_fails_when_storage_fails() {
    Runtime::block_on_compio(|runtime| async move {
        let mut failures = 0;
        for n in 1..=20 {
            let stores = Stores::new(runtime.clone(), true);
            let (left, right) = split_ranges();
            let other_key = key_in_range("other-{}", &right);
            let db = stores.open(Encoder::Hierarchical).await;
            put_raw(&db, CHECKSUM_KEY, b"1").await;
            put_storage_entry(&db, &other_key, None).await;

            stores.fs.fail_at(n);
            let result = filter_db_for_split(db.raw_kv(), &left).await;
            stores.fs.stop_failing();
            let failed = result.is_err();
            if failed {
                assert!(key_exists(&db, CHECKSUM_KEY).await);
                assert!(key_exists(&db, other_key.as_bytes()).await);
            }
            let _ = db.close().await;
            failures += usize::from(failed);
        }
        assert!(failures > 0, "no commit failed");
    })
    .expect("compio starts");
}

/// A chunk that fails to commit fails the filter.
#[test]
fn test_filter_db_for_split_fails_when_chunk_fails_to_be_committed() {
    Runtime::block_on_compio(|runtime| async move {
        let mut failures = 0;
        for n in 1..=20 {
            let stores = Stores::new(runtime.clone(), true);
            let (left, right) = split_ranges();
            let db = stores.open(Encoder::Hierarchical).await;
            for i in 0..3 {
                put_storage_entry(&db, &key_in_range(&format!("other-{i}-{{}}"), &right), None)
                    .await;
            }

            stores.fs.fail_at(n);
            let result = filter_in_chunks(db.raw_kv(), &left, 1, usize::MAX).await;
            stores.fs.stop_failing();
            let _ = db.close().await;
            failures += usize::from(result.is_err());
        }
        assert!(failures > 0, "no chunk failed");
    })
    .expect("compio starts");
}

#[test]
fn test_filter_db_for_split_logs() {
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        simulate(async move |stores| {
            let db = stores.open(Encoder::Hierarchical).await;
            let (left, right) = split_ranges();
            put_storage_entry(&db, &key_in_range("key-{}", &right), None).await;

            filter_db_for_split(db.raw_kv(), &left).await.unwrap();

            db.close().await.unwrap();
        });
    });
    let text = logs.text();
    assert!(text.contains("Filtering database for shard split hash_range_min=0"));
    assert!(text.contains("Split filter complete, committing deleted_keys=1"));
}

#[test]
fn test_db_set_split_filter_fails_when_write_fails() {
    Runtime::block_on_compio(|runtime| async move {
        let mut failures = 0;
        for n in 1..=10 {
            let stores = Stores::new(runtime.clone(), true);
            let db = stores.open(Encoder::Hierarchical).await;
            let filter = SplitFilter {
                max_hash: u32::MAX / 2,
                parent_term: 1,
                ..SplitFilter::default()
            };
            stores.fs.fail_at(n);
            let result = db.set_split_filter(filter, 0).await;
            stores.fs.stop_failing();
            if result.is_err() {
                assert_eq!(db.split_filter(), None);
            }
            let _ = db.close().await;
            failures += usize::from(result.is_err());
        }
        assert!(failures > 0, "no write failed");
    })
    .expect("compio starts");
}

/// Splits the hash space in two halves.
pub fn split_ranges() -> (HashRange, HashRange) {
    let mid = u32::MAX / 2;
    (range(0, mid), range(mid + 1, u32::MAX))
}

pub fn range(min: u32, max: u32) -> HashRange {
    HashRange {
        min,
        max,
        ..HashRange::default()
    }
}

/// The first key that `format`, with its `{}` replaced by a number, gives in
/// `hash_range`.
pub fn key_in_range(format: &str, hash_range: &HashRange) -> String {
    (0..1000)
        .map(|i| format.replace("{}", &i.to_string()))
        .find(|key| is_hash_in_range(xxh332(key.as_bytes()), hash_range))
        .expect("no key in range")
}

async fn put_storage_entry(db: &Db<SimFs>, key: &str, partition_key: Option<&str>) {
    let entry = StorageEntry {
        value: b"v".to_vec(),
        partition_key: partition_key.map(|pk| pk.as_bytes().to_vec()),
        ..StorageEntry::default()
    };
    put_record(db, key, &entry).await;
}

async fn put_record(db: &Db<SimFs>, key: &str, entry: &StorageEntry) {
    put_raw(db, key.as_bytes(), &entry.encode_to_vec()).await;
}

/// Puts the batch of notifications of `keys` at `offset`.
pub async fn put_notification_batch(db: &Db<SimFs>, offset: i64, keys: &[&str]) {
    let batch = NotificationBatch {
        offset,
        timestamp: 1000,
        notifications: keys
            .iter()
            .map(|key| NotificationEntry {
                key: Some(key.as_bytes().to_vec()),
                value: Notification {
                    r#type: NotificationType::KEY_CREATED.into(),
                    ..Notification::default()
                }
                .into(),
                ..NotificationEntry::default()
            })
            .collect(),
        ..NotificationBatch::default()
    };
    put_raw(db, &batch_key(offset), &batch.encode_to_vec()).await;
}

fn index(name: &str, secondary_key: &[u8]) -> SecondaryIndex {
    SecondaryIndex {
        index_name: name.into(),
        secondary_key: secondary_key.to_vec(),
        ..SecondaryIndex::default()
    }
}

fn indexed(indexes: &[(&str, &[u8])]) -> StorageEntry {
    StorageEntry {
        value: b"v".to_vec(),
        secondary_indexes: indexes.iter().map(|(name, key)| index(name, key)).collect(),
        ..StorageEntry::default()
    }
}

/// The key of the entry of the index `name` at `secondary_key` of the record
/// at `key`, as the leader writes it.
pub fn index_entry_key(name: &str, secondary_key: &[u8], key: &str) -> Vec<u8> {
    let mut out = format!("__oxia/idx/{name}/").into_bytes();
    out.extend_from_slice(secondary_key);
    out.push(0x01);
    path_escape(key.as_bytes(), &mut out);
    out
}

/// The shadow key of the ephemeral record at `key` of the session `id`.
pub fn shadow_key(id: i64, key: &str) -> Vec<u8> {
    let mut out = format!("__oxia/session/{id:016x}/").into_bytes();
    path_escape(key.as_bytes(), &mut out);
    out
}

/// The database of shard 1 on a cold factory, whose reads wait on the disk.
async fn cold_db(stores: &Stores) -> Db<SimFs> {
    Db::open(
        &stores.cold_factory(),
        "default",
        1,
        Some(Encoder::Hierarchical),
    )
    .await
    .unwrap()
}

fn put_of(key: &str, partition_key: Option<&str>) -> PutRequest {
    PutRequest {
        key: key.into(),
        value: b"v".to_vec(),
        partition_key: partition_key.map(Into::into),
        ..PutRequest::default()
    }
}

fn delete_of(key: &str, partition_key: Option<&str>) -> DeleteRequest {
    DeleteRequest {
        key: key.into(),
        partition_key: partition_key.map(Into::into),
        ..DeleteRequest::default()
    }
}

/// `request` as `filter_write_request_for_split` filters it.
fn filter(request: &WriteRequest, hash_range: &HashRange) -> Option<WriteRequest> {
    let bytes = request.encode_to_vec();
    let view = WriteRequestView::decode_view(&bytes).unwrap();
    filter_write_request_for_split(view, hash_range).map(|view| view.to_owned_message().unwrap())
}

fn put_keys(request: &WriteRequest) -> Vec<String> {
    request
        .puts
        .iter()
        .map(|put| String::from_utf8(put.key.clone()).unwrap())
        .collect()
}

fn delete_keys(request: &WriteRequest) -> Vec<String> {
    request
        .deletes
        .iter()
        .map(|delete| String::from_utf8(delete.key.clone()).unwrap())
        .collect()
}
