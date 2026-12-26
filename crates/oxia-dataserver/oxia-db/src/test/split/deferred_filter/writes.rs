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
use oxia_proto::io::oxia::proto::v1::{
    DeleteRequest, KeyComparisonType, PutRequest, Status, WriteRequest,
};
use oxia_rt::Runtime;

use super::super::*;
use super::fixtures::*;
use crate::split::filter::SPLIT_FILTER_KEY;
use crate::split::filter::tests::{key_in_range, split_ranges};
use crate::tests::{
    Stores, WriteFailure, delete_statuses, entry_of, get, index_key_of, key_exists, open, put,
    put_raw, shadow_of, simulate, text, write, write_of_parent,
};
use crate::{Database, DbError};

#[test]
fn test_deferred_split_filter_child_write_keeps_internal_keys() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let key = "__oxia/internal";
        put_raw(&db, key.as_bytes(), &entry_of("v")).await;
        db.reader
            .inner
            .set_deferred_split_filter(filter_excluding(key), None, 0)
            .await
            .unwrap();
        let request = WriteRequest {
            deletes: vec![DeleteRequest {
                key: key.into(),
                ..DeleteRequest::default()
            }],
            ..WriteRequest::default()
        };
        let response = write(&db, &request, 1).await.unwrap();
        assert_eq!(response.deletes[0].status.as_known(), Some(Status::OK));
        assert!(!key_exists(&db, key.as_bytes()).await);
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_recovery() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        assert!(db.reader.inner.deferred_split_filter().is_none());

        put_raw(&db, SPLIT_FILTER_KEY, &entry_of("{}")).await;
        let filter = DeferredSplitFilter {
            min_hash: 10,
            max_hash: 20,
            parent_term: 5,
            cursor: Vec::new(),
        };
        db.reader
            .inner
            .set_deferred_split_filter(filter.clone(), None, 0)
            .await
            .unwrap();
        assert_eq!(
            db.reader.inner.deferred_split_filter().as_deref(),
            Some(&filter)
        );
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(
            db.reader.inner.deferred_split_filter().as_deref(),
            Some(&filter)
        );
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_parent_writes() {
    simulate(async move |stores| {
        let parent = open(&stores.factory, "parent", 1, Some(Encoder::Natural)).await;
        let child = stores.open(Encoder::Natural).await;
        let records = deferred_split_records("key-{:03}");
        put_deferred_split_records(&parent, &records).await;
        put_deferred_split_records(&child, &records).await;
        set_left_child_filter(&child).await;

        let mut requests = Vec::new();
        for (i, record) in records.iter().enumerate() {
            requests.push(WriteRequest {
                puts: vec![
                    PutRequest {
                        expected_version_id: Some(i as i64),
                        ..record.put("updated")
                    },
                    PutRequest {
                        expected_version_id: Some(-1),
                        ..record.put("created")
                    },
                ],
                ..WriteRequest::default()
            });
            if i % 2 == 0 {
                requests.push(WriteRequest {
                    deletes: vec![record.delete()],
                    ..WriteRequest::default()
                });
            }
        }
        requests.push(WriteRequest {
            puts: vec![put("last", "last")],
            ..WriteRequest::default()
        });

        for (i, request) in requests.iter().enumerate() {
            let offset = i as i64 + 1;
            let parent_response = write(&parent, request, offset).await.unwrap();
            let child_response = write_of_parent(&child, request, offset).await;
            assert_eq!(parent_response, child_response, "write {i}");
        }

        for record in records.iter().filter(|record| record.kept) {
            let request = get_request(&record.key, KeyComparisonType::EQUAL);
            let expected = get(&parent, &request).await.unwrap();
            let actual = get(&child, &request).await.unwrap();
            assert_eq!(expected, actual, "{}", record.key);
        }
        parent.close().await.unwrap();
        child.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_child_writes() {
    simulate(async move |stores| {
        let (left, _) = split_ranges();
        let db = stores.open(Encoder::Natural).await;
        let records = deferred_split_records("key-{:03}");
        put_deferred_split_records(&db, &records).await;
        set_left_child_filter(&db).await;
        let dropped: Vec<_> = records.iter().filter(|record| !record.kept).collect();
        let (created, deleted) = (dropped[0], dropped[1]);

        let request = WriteRequest {
            puts: vec![PutRequest {
                partition_key: Some(partition_key_in(&left).into()),
                expected_version_id: Some(-1),
                ..put(&created.key, "child")
            }],
            ..WriteRequest::default()
        };
        let response = write(&db, &request, 100).await.unwrap();
        assert_eq!(response.puts[0].status.as_known(), Some(Status::OK));
        assert_eq!(response.puts[0].version.modifications_count, 0);
        let found = get(&db, &get_request(&created.key, KeyComparisonType::EQUAL))
            .await
            .unwrap();
        assert_eq!(found.value.as_deref(), Some(b"child".as_slice()));
        assert_eq!(
            found.version.version_id,
            response.puts[0].version.version_id
        );

        let request = WriteRequest {
            deletes: vec![deleted.delete()],
            ..WriteRequest::default()
        };
        let response = write(&db, &request, 101).await.unwrap();
        assert_eq!(
            response.deletes[0].status.as_known(),
            Some(Status::KEY_NOT_FOUND)
        );

        let held = held_keys(&db).await;
        assert!(held.contains(&created.key));
        assert!(!held.contains(&deleted.key));
        assert_eq!(held.len(), records.len() - 1);
        db.close().await.unwrap();
    });
}

/// The internal keys of a record that the child doesn't keep go with it, whether a write of the
/// child finds it, or a step goes over it: its shadow key, and the entries of its indexes. Not in
/// the Go tests, which fail the callback that deletes them.
#[test]
fn the_internal_keys_of_a_dropped_record_go_with_it() {
    simulate(async move |stores| {
        const SESSION_ID: i64 = 5;
        let (left, right) = split_keys_with("key-{}", 4);
        let records = split_child_records(SESSION_ID, &left, &right);
        let db = new_split_child_db(&stores, &records).await;
        // The record at `key`, its entry of the index, and its shadow key
        let keys_of = |key: &str| {
            let record = records.puts.iter().find(|put| put.key == key.as_bytes());
            let secondary_key = text(&record.unwrap().secondary_indexes[0].secondary_key);
            let key = key.as_bytes();
            let entry = index_key_of(key, "idx", &secondary_key);
            [key.to_vec(), entry, shadow_of(SESSION_ID, key)]
        };
        let held = async |key: &str| {
            let mut held = Vec::new();
            for key in keys_of(key) {
                held.push(key_exists(&db, &key).await);
            }
            held
        };
        // Every other record is of the session
        for key in [&left[0], &right[0], &right[2]] {
            assert_eq!(held(key).await, [true; 3], "{key}");
        }

        let request = WriteRequest {
            deletes: vec![DeleteRequest {
                key: right[0].as_bytes().to_vec(),
                ..DeleteRequest::default()
            }],
            ..WriteRequest::default()
        };
        let response = write(&db, &request, 2).await.unwrap();
        assert_eq!(delete_statuses(&response), [Status::KEY_NOT_FOUND]);
        assert_eq!(held(&right[0]).await, [false; 3]);
        assert_eq!(held(&right[2]).await, [true; 3]);

        apply_split_filter_step(&db, 3, 100, 0).await;
        assert_eq!(held(&right[2]).await, [false; 3]);
        assert_eq!(held(&left[0]).await, [true; 3]);
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_child_write_fails_on_unreadable_record() {
    simulate(async move |stores| {
        let (_, right) = split_ranges();
        let db = stores.open(Encoder::Natural).await;
        let key = key_in_range("other-{}", &right);
        put_raw(&db, key.as_bytes(), &[0xff, 0xff]).await;
        set_left_child_filter(&db).await;

        let request = WriteRequest {
            puts: vec![put(&key, "child")],
            ..WriteRequest::default()
        };
        let err = write(&db, &request, 100).await.unwrap_err();
        let corrupted = matches!(err, WriteFailure::Failed(DbError::CorruptedRecord { .. }));
        assert!(corrupted, "{err}");
        assert!(key_exists(&db, key.as_bytes()).await);
        db.close().await.unwrap();
    });
}

#[test]
fn test_db_set_deferred_split_filter_fails_when_write_fails() {
    Runtime::block_on_compio(|runtime| async move {
        let mut failures = 0;
        for n in 1..=20 {
            let stores = Stores::new(runtime.clone(), true);
            let db = stores.open(Encoder::Natural).await;
            let filter = DeferredSplitFilter {
                max_hash: u32::MAX / 2,
                parent_term: 1,
                ..DeferredSplitFilter::default()
            };
            stores.fs.fail_at(n);
            let result = db
                .reader
                .inner
                .set_deferred_split_filter(filter, None, 0)
                .await;
            stores.fs.stop_failing();
            if result.is_err() {
                assert!(db.reader.inner.deferred_split_filter().is_none());
            }
            let _ = db.close().await;
            failures += usize::from(result.is_err());
        }
        assert!(failures > 0, "no write failed");
    })
    .expect("compio starts");
}
