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

use buffa::{Message, MessageView};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRequest, KeyComparisonType, PutRequest, Status, WriteRequest, WriteRequestView,
    WriteResponse,
};
use oxia_rt::Runtime;

use super::super::split_deferred_filter::*;
use super::fixtures::*;
use crate::split_filter::SPLIT_FILTER_KEY;
use crate::split_filter::tests::{key_in_range, split_ranges};
use crate::tests::{
    FAILURE_KEY, FakeCallback, Stores, entry_of, get, key_exists, put, put_raw, simulate,
};
use crate::{Db, DbError, NoOpCallback};

#[test]
fn test_deferred_split_filter_child_write_keeps_internal_keys() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let key = "__oxia/internal";
        put_raw(&db, key.as_bytes(), &entry_of("v")).await;
        db.set_deferred_split_filter(filter_excluding(key), None, 0)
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
        assert!(db.deferred_split_filter().is_none());

        put_raw(&db, SPLIT_FILTER_KEY, &entry_of("{}")).await;
        let filter = DeferredSplitFilter {
            min_hash: 10,
            max_hash: 20,
            parent_term: 5,
            cursor: Vec::new(),
        };
        db.set_deferred_split_filter(filter.clone(), None, 0)
            .await
            .unwrap();
        assert_eq!(db.deferred_split_filter().as_deref(), Some(&filter));
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.deferred_split_filter().as_deref(), Some(&filter));
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_parent_writes() {
    simulate(async move |stores| {
        let parent = Db::open(&stores.factory, "parent", 1, Some(Encoder::Natural))
            .await
            .unwrap();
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
            let bytes = request.encode_to_vec();
            let mut parent_response = WriteResponse::default();
            parent
                .process_write(
                    WriteRequestView::decode_view(&bytes).unwrap(),
                    offset,
                    0,
                    &mut NoOpCallback,
                    &mut parent_response,
                )
                .await
                .unwrap();
            let mut child_response = WriteResponse::default();
            child
                .process_split_parent_write(
                    WriteRequestView::decode_view(&bytes).unwrap(),
                    offset,
                    0,
                    &mut NoOpCallback,
                    &mut child_response,
                )
                .await
                .unwrap();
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
        assert!(matches!(err, DbError::CorruptedRecord { .. }), "{err}");
        assert!(key_exists(&db, key.as_bytes()).await);
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_child_write_fails_when_drop_callback_fails() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_raw(&db, FAILURE_KEY.as_bytes(), &entry_of("v")).await;
        db.set_deferred_split_filter(filter_excluding(FAILURE_KEY), None, 0)
            .await
            .unwrap();

        let request = WriteRequest {
            deletes: vec![DeleteRequest {
                key: FAILURE_KEY.into(),
                ..DeleteRequest::default()
            }],
            ..WriteRequest::default()
        };
        let bytes = request.encode_to_vec();
        let err = db
            .process_write(
                WriteRequestView::decode_view(&bytes).unwrap(),
                0,
                0,
                &mut FakeCallback::failure(),
                &mut WriteResponse::default(),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, DbError::CorruptedRecord { .. }), "{err}");
        assert!(key_exists(&db, FAILURE_KEY.as_bytes()).await);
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
            let result = db.set_deferred_split_filter(filter, None, 0).await;
            stores.fs.stop_failing();
            if result.is_err() {
                assert!(db.deferred_split_filter().is_none());
            }
            let _ = db.close().await;
            failures += usize::from(result.is_err());
        }
        assert!(failures > 0, "no write failed");
    })
    .expect("compio starts");
}
