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

use buffa::{Message, MessageView};
use oxia_key::hash::xxh332;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRequest, GetRequest, GetRequestView, GetResponse, KeyComparisonType, ListRequestView,
    PutRequest, RangeScanRequestView, Status, WriteRequest,
};
use roble::sim::SimFs;

use super::fixtures::{
    apply_split_filter_step, cold, compare, large_records, large_value, new_split_child_db,
    split_child_records, split_keys_with, warm_index, with_separators,
};
use crate::sec_indexes::tests::{
    get_index, get_request, list_index, list_request, scan_index, scan_request, scanned,
};
use crate::sec_indexes::{
    IndexGetBuf, secondary_index_get, secondary_index_list, secondary_index_range_scan,
};
use crate::split::filter::is_hash_in_range;
use crate::split::filter::tests::split_ranges;
use crate::tests::{index, index_key_of, poll_now, simulate, text, write};
use crate::{Database, DatabaseReader, Db, DbReader};

#[test]
fn test_secondary_indexes_deferred_split_filter() {
    simulate(async |stores| {
        let (left, right) = split_keys_with("key-{}", 5);
        let write = split_child_records(5, &left, &right);
        let db = new_split_child_db(&stores, &write).await;
        let mut kept: Vec<(String, String)> = write.puts[1..]
            .iter()
            .filter(|put| in_child(&put.key))
            .map(|put| {
                (
                    text(&put.secondary_indexes[0].secondary_key),
                    text(&put.key),
                )
            })
            .collect();
        kept.sort_by(|a, b| compare(&db, &a.0, &b.0).then_with(|| compare(&db, &a.1, &b.1)));
        let primaries: Vec<String> = kept.iter().map(|(_, primary)| primary.clone()).collect();

        assert_eq!(index_list(&db, "sec-", "sec-~", false).await, primaries);
        assert_eq!(index_range_scan(&db, "sec-", "sec-~").await, primaries);

        for i in -1..=7 {
            let key = format!("sec-{i:02}");
            let expected: Vec<String> = kept
                .iter()
                .filter(|(secondary, _)| *secondary == key)
                .map(|(_, primary)| primary.clone())
                .collect();
            assert_eq!(index_list(&db, &key, &key, true).await, expected, "{key}");
        }

        for i in -1..=7 {
            let probe = format!("sec-{i:02}");
            for comparison in [
                KeyComparisonType::EQUAL,
                KeyComparisonType::FLOOR,
                KeyComparisonType::LOWER,
                KeyComparisonType::CEILING,
                KeyComparisonType::HIGHER,
            ] {
                let mut expected: Option<&(String, String)> = None;
                for entry in &kept {
                    let order = compare(&db, &entry.0, &probe);
                    let other_key = expected.is_none_or(|e| entry.0 != e.0);
                    let matches = match comparison {
                        KeyComparisonType::EQUAL => order.is_eq() && expected.is_none(),
                        KeyComparisonType::FLOOR => order.is_le() && other_key,
                        KeyComparisonType::LOWER => order.is_lt() && other_key,
                        KeyComparisonType::CEILING => order.is_ge() && expected.is_none(),
                        _ => order.is_gt() && expected.is_none(),
                    };
                    if matches {
                        expected = Some(entry);
                    }
                }
                let response = index_get(&db, &probe, comparison).await;
                let context = format!("{comparison:?} {probe}");
                let Some(expected) = expected else {
                    assert_eq!(
                        response.status.as_known(),
                        Some(Status::KEY_NOT_FOUND),
                        "{context}"
                    );
                    continue;
                };
                assert_eq!(response.status.as_known(), Some(Status::OK), "{context}");
                assert_eq!(
                    response.secondary_index_key.as_deref(),
                    Some(expected.0.as_bytes()),
                    "{context}"
                );
                assert!(in_child(response.key.as_deref().unwrap()), "{context}");
            }
        }
        db.close().await.unwrap();
    });
}

#[test]
fn test_secondary_indexes_deferred_split_filter_racing_last_step() {
    simulate(async |stores| {
        let (left, right) = split_keys_with("key-{}", 5);
        let write = split_child_records(5, &left, &right);
        let mut db = new_split_child_db(&stores, &write).await;

        let request = list_request(Some("idx"), "sec-", "sec-~", false);
        let bytes = request.encode_to_vec();
        let reader = db.reader().clone();
        let view = ListRequestView::decode_view(&bytes).unwrap();
        let mut it = secondary_index_list(&reader.inner, &view).await.unwrap();
        apply_split_filter_step(&mut db, 2, write.puts.len() as u32, 0).await;
        assert!(db.reader.inner.deferred_split_filter().is_none());
        let mut listed = Vec::new();
        while it.is_valid() {
            listed.push(text(it.key()));
            it.next().await.unwrap();
        }
        drop(it);
        drop(reader);
        let mut expected = left.clone();
        expected.sort();
        listed.sort();
        assert_eq!(listed, expected);
        db.close().await.unwrap();
    });
}

#[test]
fn test_secondary_indexes_deferred_split_filter_racing_last_step_floor() {
    simulate(async |stores| {
        let (left, right) = split_keys_with("key-{}", 5);
        let write = with_separators(split_child_records(5, &left, &right));
        let mut db = cold(&stores, new_split_child_db(&stores, &write).await).await;

        let reader = db.reader().clone();
        stores.fs.pause_at(1);
        let response = {
            let mut get = pin!(index_get(&reader, "sec-06", KeyComparisonType::FLOOR));
            assert!(poll_now(get.as_mut()).is_pending());
            apply_split_filter_step(&mut db, 2, write.puts.len() as u32, 0).await;
            assert!(db.reader.inner.deferred_split_filter().is_none());
            get.await
        };
        assert_eq!(response.status, Status::OK);
        assert_eq!(
            response.secondary_index_key.as_deref(),
            Some(&b"sec-04"[..])
        );
        assert_eq!(response.key.as_deref(), Some(left[4].as_bytes()));
        drop(reader);
        db.close().await.unwrap();
    });
}

#[test]
fn test_secondary_indexes_deferred_split_filter_replaced_record() {
    simulate(async |stores| {
        let (left, right) = split_keys_with("key-{}", 5);
        let request = split_child_records(5, &left, &right);
        let mut db = new_split_child_db(&stores, &request).await;
        let filter = db.reader.inner.deferred_split_filter().unwrap();

        let reader = db.reader().clone();
        let mut it = reader
            .inner
            .key_prefix_iterator(b"__oxia/idx/idx/", b"")
            .unwrap();
        let replace = WriteRequest {
            puts: vec![PutRequest {
                key: right[0].as_bytes().to_vec(),
                value: b"child".to_vec(),
                partition_key: Some(left[0].as_bytes().to_vec()),
                ..PutRequest::default()
            }],
            ..WriteRequest::default()
        };
        write(&mut db, &replace, 2).await.unwrap();
        let entry = index_key_of(right[0].as_bytes(), "idx", "sec-05");
        assert!(!it.keeps_index_entry(&filter, &entry).await.unwrap());
        drop(it);
        drop(reader);
        assert!(index_list(&db, "sec-05", "sec-06", false).await.is_empty());
        db.close().await.unwrap();
    });
}

#[test]
fn test_secondary_indexes_deferred_split_filter_racing_writes() {
    for scan in [false, true] {
        simulate(async move |stores| {
            let (left, right) = split_keys_with("key-{}", 5);
            let mut db = new_split_child_db(&stores, &split_child_records(5, &left, &right)).await;
            let race = WriteRequest {
                puts: vec![PutRequest {
                    key: left[2].as_bytes().to_vec(),
                    value: b"moved".to_vec(),
                    secondary_indexes: vec![index("idx", "sec-99")],
                    ..PutRequest::default()
                }],
                deletes: vec![DeleteRequest {
                    key: left[1].as_bytes().to_vec(),
                    ..DeleteRequest::default()
                }],
                ..WriteRequest::default()
            };
            let reader = db.reader().clone();
            let mut keys = Vec::new();
            if scan {
                let request = scan_request(Some("idx"), "sec-", "sec-~", false);
                let bytes = request.encode_to_vec();
                let view = RangeScanRequestView::decode_view(&bytes).unwrap();
                let mut it = secondary_index_range_scan(&reader.inner, &view)
                    .await
                    .unwrap();
                write(&mut db, &race, 2).await.unwrap();
                while it.is_valid() {
                    let record = it.record();
                    let key = text(record.key.as_deref().unwrap());
                    let secondary = format!("sec-{:02}", keys.len());
                    assert_eq!(
                        record.secondary_index_key.as_deref(),
                        Some(secondary.as_bytes())
                    );
                    assert_eq!(
                        record.value.as_deref(),
                        Some(format!("value-{key}").as_bytes())
                    );
                    keys.push(key);
                    it.next().await.unwrap();
                }
            } else {
                let request = list_request(Some("idx"), "sec-", "sec-~", false);
                let bytes = request.encode_to_vec();
                let view = ListRequestView::decode_view(&bytes).unwrap();
                let mut it = secondary_index_list(&reader.inner, &view).await.unwrap();
                write(&mut db, &race, 2).await.unwrap();
                while it.is_valid() {
                    keys.push(text(it.key()));
                    it.next().await.unwrap();
                }
            }
            assert_eq!(keys, left, "scan: {scan}");
            drop(reader);
            db.close().await.unwrap();
        });
    }
}

#[test]
fn test_secondary_indexes_deferred_split_filter_racing_writes_get() {
    simulate(async |stores| {
        let (left, right) = split_keys_with("key-{}", 5);
        let db = new_split_child_db(
            &stores,
            &with_separators(split_child_records(5, &left, &right)),
        )
        .await;
        let mut db = cold(&stores, db).await;
        let race = WriteRequest {
            puts: vec![PutRequest {
                key: left[2].as_bytes().to_vec(),
                value: b"moved".to_vec(),
                secondary_indexes: vec![index("idx", "sec-99")],
                ..PutRequest::default()
            }],
            deletes: vec![DeleteRequest {
                key: left[1].as_bytes().to_vec(),
                ..DeleteRequest::default()
            }],
            ..WriteRequest::default()
        };
        let request = GetRequest {
            include_value: true,
            ..get_request("idx", "sec-02", KeyComparisonType::EQUAL)
        };
        let bytes = request.encode_to_vec();
        let view = GetRequestView::decode_view(&bytes).unwrap();
        let (mut buf, mut response) = (IndexGetBuf::default(), GetResponse::default());

        let reader = db.reader().clone();
        stores.fs.pause_at(1);
        {
            let mut get = pin!(secondary_index_get(
                &reader.inner,
                &view,
                &mut buf,
                &mut response
            ));
            assert!(poll_now(get.as_mut()).is_pending());
            write(&mut db, &race, 2).await.unwrap();
            get.await.unwrap();
        }
        assert_eq!(response.status, Status::OK);
        assert_eq!(response.key.as_deref(), Some(left[2].as_bytes()));
        let value = format!("value-{}", left[2]);
        assert_eq!(response.value.as_deref(), Some(value.as_bytes()));
        drop(reader);
        db.close().await.unwrap();
    });
}

#[test]
fn test_secondary_indexes_deferred_split_filter_query_end() {
    simulate(async |stores| {
        let (left, right) = split_keys_with("key-{}", 100);
        let large = large_value();
        let mut write = WriteRequest {
            puts: vec![PutRequest {
                key: left[0].as_bytes().to_vec(),
                value: large.clone(),
                secondary_indexes: vec![index("idx", "a")],
                ..PutRequest::default()
            }],
            ..WriteRequest::default()
        };
        for (i, key) in right.iter().enumerate() {
            write.puts.push(PutRequest {
                key: key.as_bytes().to_vec(),
                value: large.clone(),
                secondary_indexes: vec![index("idx", &format!("b-{i:03}"))],
                ..PutRequest::default()
            });
        }
        let db = cold(&stores, new_split_child_db(&stores, &write).await).await;
        warm_index(&db).await;
        let reads = db.reader().stats().await.read_ops_total;
        let ops = stores.fs.ops();
        assert_eq!(
            index_list(&db, "a", "b", false).await,
            vec![left[0].clone()]
        );
        assert_eq!(stores.fs.ops(), ops + 1);
        assert_eq!(db.reader().stats().await.read_ops_total, reads + 1);
        let ops = stores.fs.ops();
        for comparison in [KeyComparisonType::EQUAL, KeyComparisonType::FLOOR] {
            let response = index_get(&db, "a", comparison).await;
            assert_eq!(
                response.key.as_deref(),
                Some(left[0].as_bytes()),
                "{comparison:?}"
            );
        }
        assert_eq!(stores.fs.ops(), ops);
        db.close().await.unwrap();
    });
}

#[test]
fn test_kept_index_entries_iterator_fails_when_entry_check_fails() {
    simulate(async |stores| {
        let (left, right) = split_keys_with("key-{}", 5);
        let db = new_split_child_db(&stores, &large_records(&left, &right)).await;
        let db = cold(&stores, db).await;
        warm_index(&db).await;

        stores.fs.fail_at(1);
        let request = list_request(Some("idx"), "sec-", "sec-~", false);
        let bytes = request.encode_to_vec();
        let view = ListRequestView::decode_view(&bytes).unwrap();
        let listed = secondary_index_list(&db.reader.inner, &view).await;
        stores.fs.stop_failing();
        let err = listed.unwrap_err();
        assert!(err.to_string().contains("simulated failure"), "{err}");
        db.close().await.unwrap();
    });
}

/// Whether the child keeps the record at `key`, which has no partition key.
fn in_child(key: &[u8]) -> bool {
    is_hash_in_range(xxh332(key), &split_ranges().0)
}

/// The keys of the records that the index lists from the secondary key `start` up to `end`,
/// included if `end_inclusive`.
async fn index_list(db: &Db<SimFs>, start: &str, end: &str, end_inclusive: bool) -> Vec<String> {
    list_index(db, &list_request(Some("idx"), start, end, end_inclusive)).await
}

/// The keys of the records that a scan of the index returns from the secondary key `start` up to
/// `end`.
async fn index_range_scan(db: &Db<SimFs>, start: &str, end: &str) -> Vec<String> {
    let records = scan_index(db, &scan_request(Some("idx"), start, end, false)).await;
    let found = |record: &GetResponse| record.status == Status::OK;
    assert!(records.iter().all(found));
    let keys = scanned(&records).into_iter().map(|(key, _, _)| key);
    keys.collect()
}

/// The record that `comparison` finds from the secondary key `key`, without its value.
async fn index_get(
    db: &impl AsRef<DbReader<SimFs>>,
    key: &str,
    comparison: KeyComparisonType,
) -> GetResponse {
    let request = get_request("idx", key, comparison);
    get_index(db, &request).await.unwrap()
}
