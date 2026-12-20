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
use oxia_common::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, GetResponse, KeyComparisonType, ListRequest, PutRequest, RangeScanRequest,
    WriteRequest,
};

use super::fixtures::*;
use crate::db::DbError;
use crate::db::split_filter::tests::{key_in_range, split_ranges};
use crate::db::tests::{
    FAILURE_KEY, FakeCallback, entry_of, get, key_exists, list, put, put_raw, simulate, text,
};

#[test]
fn test_deferred_split_filter_steps() {
    const STEP_RECORDS: u32 = 5;
    simulate(async |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let records = deferred_split_records("key-{:03}");
        put_deferred_split_records(&db, &records).await;
        set_left_child_filter(&db).await;
        let mut all: Vec<String> = records.iter().map(|record| record.key.clone()).collect();
        sort_keys(&db, &mut all);
        let kept = kept_keys(&db, &records);
        assert!(db.stats().await.split_filter_pending);

        let mut offset = 100;
        let mut step = 1;
        while db.deferred_split_filter().is_some() {
            assert!(
                step <= all.len().div_ceil(STEP_RECORDS as usize),
                "too many steps"
            );
            apply_split_filter_step(&db, offset, STEP_RECORDS, 0).await;
            offset += 1;
            let expected: Vec<String> = all
                .iter()
                .enumerate()
                .filter(|(i, key)| *i >= step * STEP_RECORDS as usize || kept.contains(key))
                .map(|(_, key)| key.clone())
                .collect();
            assert_eq!(held_keys(&db).await, expected, "step {step}");
            if step == 2 {
                let filter = db.deferred_split_filter().unwrap();
                assert!(!filter.cursor.is_empty());
                db.close().await.unwrap();
                db = stores.open(Encoder::Natural).await;
                assert_eq!(db.deferred_split_filter(), Some(filter));
            }
            step += 1;
        }
        assert_eq!(held_keys(&db).await, kept);
        assert!(!db.stats().await.split_filter_pending);
        assert_eq!(db.read_commit_offset().await.unwrap(), offset - 1);

        apply_split_filter_step(&db, offset, STEP_RECORDS, 0).await;
        assert!(db.deferred_split_filter().is_none());
        assert_eq!(held_keys(&db).await, kept);
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert!(db.deferred_split_filter().is_none());
        assert_eq!(held_keys(&db).await, kept);
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_step_bytes() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let records = deferred_split_records("key-{:03}");
        put_deferred_split_records(&db, &records).await;
        set_left_child_filter(&db).await;
        let max_records = records.len() as u32;

        apply_split_filter_step(&db, 100, max_records, 1).await;
        apply_split_filter_step(&db, 101, max_records, 1).await;
        let held = held_keys(&db).await;
        let mut all: Vec<String> = records.iter().map(|record| record.key.clone()).collect();
        sort_keys(&db, &mut all);
        let kept = kept_keys(&db, &records);
        for key in &all[2..] {
            assert!(held.contains(key), "{key}");
        }
        for key in &all[..2] {
            assert_eq!(kept.contains(key), held.contains(key), "{key}");
        }
        assert!(db.deferred_split_filter().is_some());

        apply_split_filter_step(&db, 102, max_records, 0).await;
        assert!(db.deferred_split_filter().is_none());
        assert_eq!(held_keys(&db).await, kept);
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_steps_hierarchical_keys() {
    simulate(async |stores| {
        let (left, right) = split_ranges();
        let db = stores.open(Encoder::Hierarchical).await;
        let partitioned = |key: &[u8], value: &str, range| PutRequest {
            key: key.to_vec(),
            value: value.into(),
            partition_key: Some(partition_key_in(range).into()),
            ..PutRequest::default()
        };
        let request = WriteRequest {
            puts: vec![
                partitioned(b"a\xff/b", "kept", &left),
                partitioned(b"b/x", "other", &right),
                partitioned(b"c/y", "other", &right),
            ],
            ..WriteRequest::default()
        };
        write(&db, &request, 0).await.unwrap();
        set_left_child_filter(&db).await;

        let mut offset = 100;
        while db.deferred_split_filter().is_some() {
            assert!(offset < 103, "too many steps");
            apply_split_filter_step(&db, offset, 1, 0).await;
            offset += 1;
        }
        let request = GetRequest {
            key: b"a\xff/b".to_vec(),
            include_value: true,
            ..GetRequest::default()
        };
        let response = get(&db, &request).await.unwrap();
        assert_eq!(response.value.as_deref(), Some(b"kept".as_slice()));
        assert_eq!(held_keys(&db).await.len(), 1);
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_step_keeps_child_records() {
    simulate(async |stores| {
        let (left, _) = split_ranges();
        let db = stores.open(Encoder::Natural).await;
        let records = deferred_split_records("key-{:03}");
        put_deferred_split_records(&db, &records).await;
        set_left_child_filter(&db).await;
        let replaced = &records.iter().find(|record| !record.kept).unwrap().key;
        let request = WriteRequest {
            puts: vec![PutRequest {
                partition_key: Some(partition_key_in(&left).into()),
                ..put(replaced, "child")
            }],
            ..WriteRequest::default()
        };
        write(&db, &request, 100).await.unwrap();

        apply_split_filter_step(&db, 101, records.len() as u32, 0).await;
        assert!(db.deferred_split_filter().is_none());
        let response = get(&db, &get_request(replaced, KeyComparisonType::EQUAL))
            .await
            .unwrap();
        assert_eq!(response.value.as_deref(), Some(b"child".as_slice()));
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_unreadable_record() {
    simulate(async |stores| {
        let (left, right) = split_ranges();
        let db = stores.open(Encoder::Natural).await;
        let kept_key = key_in_range("kept-{}", &left);
        let other_key = key_in_range("other-{}", &right);
        for key in [&kept_key, &other_key] {
            put_raw(&db, key.as_bytes(), &[0xff, 0xff]).await;
        }
        set_left_child_filter(&db).await;

        assert_eq!(
            list(&db, &ListRequest::default()).await,
            vec![kept_key.clone()]
        );
        apply_split_filter_step(&db, 100, 10, 0).await;
        assert!(db.deferred_split_filter().is_none());
        assert_eq!(held_keys(&db).await, vec![kept_key]);
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_range_scan_racing_last_step() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let records = deferred_split_records("key-{:03}");
        put_deferred_split_records(&db, &records).await;
        set_left_child_filter(&db).await;
        let kept = kept_keys(&db, &records);

        let request = RangeScanRequest::default().encode_to_vec();
        let view =
            oxia_proto::io::oxia::proto::v1::RangeScanRequestView::decode_view(&request).unwrap();
        let mut it = db.range_scan(&view).await.unwrap();
        apply_split_filter_step(&db, 100, records.len() as u32, 0).await;
        assert!(
            db.deferred_split_filter().is_none(),
            "the last step didn't run"
        );
        let mut scanned = Vec::new();
        while it.is_valid() {
            let mut record = GetResponse::default();
            it.record(&mut record).unwrap();
            scanned.push(text(record.key.as_deref().unwrap()));
            it.next().await.unwrap();
        }
        assert_eq!(scanned, kept);
        drop(it);
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_step_fails_when_drop_callback_fails() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_raw(&db, FAILURE_KEY.as_bytes(), &entry_of("v")).await;
        let filter = filter_excluding(FAILURE_KEY);
        db.set_deferred_split_filter(filter.clone(), None, 0)
            .await
            .unwrap();

        let err = control(&db, &step_request(100, 0), 0, &mut FakeCallback::failure())
            .await
            .unwrap_err();
        assert!(matches!(err, DbError::CorruptedRecord { .. }), "{err}");
        assert!(key_exists(&db, FAILURE_KEY.as_bytes()).await);
        assert_eq!(db.deferred_split_filter().as_deref(), Some(&filter));
        db.close().await.unwrap();
    });
}
