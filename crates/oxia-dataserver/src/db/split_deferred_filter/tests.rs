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

use std::cmp::Ordering;

use buffa::Message;
use oxia_common::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRequest, GetRequest, GetResponse, KeyComparisonType, ListRequest, PutRequest,
    RangeScanRequest, Status, WriteRequest, WriteRequestView, WriteResponse,
};
use oxia_proto::proto::{ControlRequest, SplitFilterRequest};
use roble::sim::SimFs;

use super::*;
use crate::db::split_filter::is_hash_in_range;
use crate::db::split_filter::tests::{index_entry_key, key_in_range, split_ranges};
use crate::db::tests::{
    FAILURE_KEY, FakeCallback, entry_of, get, index, key_exists, list, put, put_raw, range_scan,
    simulate, simulate_with_wal, text,
};
use crate::db::{NoOpCallback, SplitFilter};

#[test]
fn test_deferred_split_filter_reads() {
    for (encoder, format) in [
        (Encoder::Natural, "key-{:03}"),
        (Encoder::Hierarchical, "/a/key-{:03}"),
        (Encoder::Hierarchical, "/a/{}/b"),
    ] {
        simulate(async |stores| {
            let db = stores.open(encoder).await;
            let records = deferred_split_records(format);
            put_deferred_split_records(&db, &records).await;
            set_left_child_filter(&db).await;
            let kept = kept_keys(&db, &records);
            assert!(!kept.is_empty() && kept.len() < records.len());

            let mut probes: Vec<String> = ["", "/", "~", "/a/", "/a/~"].map(String::from).to_vec();
            for record in &records {
                probes.push(record.key.clone());
                probes.push(format!("{}0", record.key));
                probes.push(record.key[..record.key.len() - 1].to_owned());
            }
            for probe in &probes {
                for comparison in COMPARISONS {
                    let response = get(&db, &get_request(probe, comparison)).await.unwrap();
                    let context = format!("{encoder:?} {comparison:?} {probe:?}");
                    let Some(expected) = expected_get(&db, &kept, probe, comparison) else {
                        assert_eq!(
                            response.status.as_known(),
                            Some(Status::KEY_NOT_FOUND),
                            "{context}"
                        );
                        continue;
                    };
                    assert_eq!(response.status.as_known(), Some(Status::OK), "{context}");
                    let value = format!("value-{expected}");
                    assert_eq!(
                        response.value.as_deref(),
                        Some(value.as_bytes()),
                        "{context}"
                    );
                    if comparison != KeyComparisonType::EQUAL {
                        assert_eq!(
                            response.key.as_deref(),
                            Some(expected.as_bytes()),
                            "{context}"
                        );
                    }
                }
            }

            assert_eq!(list(&db, &ListRequest::default()).await, kept);
            let scanned = range_scan(&db, &RangeScanRequest::default()).await;
            for record in &scanned {
                let key = text(record.key.as_deref().unwrap());
                assert_eq!(
                    record.value.as_deref(),
                    Some(format!("value-{key}").as_bytes())
                );
            }
            let keys: Vec<String> = scanned
                .iter()
                .map(|record| text(record.key.as_deref().unwrap()))
                .collect();
            assert_eq!(keys, kept);
            db.close().await.unwrap();
        });
    }
}

#[test]
fn test_deferred_split_filter_list_seek() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let records = deferred_split_records("key-{:03}");
        put_deferred_split_records(&db, &records).await;
        set_left_child_filter(&db).await;
        let kept = kept_keys(&db, &records);

        let request = ListRequest::default().encode_to_vec();
        let view = oxia_proto::io::oxia::proto::v1::ListRequestView::decode_view(&request).unwrap();
        let mut it = db.list(&view).await.unwrap();
        for record in &records {
            let ceiling = expected_get(&db, &kept, &record.key, KeyComparisonType::CEILING);
            assert_eq!(
                it.seek_ge(record.key.as_bytes()).await.unwrap(),
                ceiling.is_some()
            );
            if let Some(ceiling) = ceiling {
                assert_eq!(text(it.key()), ceiling);
            }
            let lower = expected_get(&db, &kept, &record.key, KeyComparisonType::LOWER);
            assert_eq!(
                it.seek_lt(record.key.as_bytes()).await.unwrap(),
                lower.is_some()
            );
            if let Some(lower) = lower {
                assert_eq!(text(it.key()), lower);
                // Back to the kept record before it
                let before = expected_get(&db, &kept, &lower, KeyComparisonType::LOWER);
                assert_eq!(it.prev().await.unwrap(), before.is_some());
                if let Some(before) = before {
                    assert_eq!(text(it.key()), before);
                }
            }
        }
        drop(it);
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_internal_keys() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let records = deferred_split_records("key-{:03}");
        put_deferred_split_records(&db, &records).await;
        set_left_child_filter(&db).await;

        let request = ListRequest {
            include_internal_keys: true,
            ..ListRequest::default()
        };
        let listed = list(&db, &request).await;
        assert!(listed.contains(&"__oxia/split-deferred-filter".to_owned()));
        assert!(listed.contains(&"__oxia/commit-offset".to_owned()));
        for record in &records {
            assert_eq!(listed.contains(&record.key), record.kept, "{}", record.key);
        }
        let response = get(
            &db,
            &get_request("__oxia/last-version-id", KeyComparisonType::EQUAL),
        )
        .await
        .unwrap();
        assert_eq!(response.status.as_known(), Some(Status::OK));
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_recovery() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        assert!(db.deferred_split_filter().is_none());

        // The snapshot of a parent that is itself the child of an earlier split
        let split_filter = SplitFilter {
            min_hash: 0,
            max_hash: 100,
            parent_term: 2,
        };
        db.set_split_filter(split_filter, 0).await.unwrap();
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
        assert_eq!(db.split_filter(), None);
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.deferred_split_filter().as_deref(), Some(&filter));
        assert_eq!(db.split_filter(), None);
        db.close().await.unwrap();
    });
}

/// A child that holds all the records of its parent applies the writes of the
/// parent as the parent does, with the records of the other child, and
/// assigns the same version ids.
#[test]
fn test_deferred_split_filter_parent_writes() {
    simulate(async |stores| {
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

/// The writes of the child's own terms don't see the records it doesn't
/// keep: a record written at the key of one is created, and a deletion
/// doesn't find it.
#[test]
fn test_deferred_split_filter_child_writes() {
    simulate(async |stores| {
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

/// Each step goes through the next records, from where the previous one
/// stopped, after a restart too, and deletes those the child doesn't keep,
/// until a step reaches the last record.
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
        assert!(db.stats().await.unwrap().split_filter_pending);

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
        assert!(!db.stats().await.unwrap().split_filter_pending);
        assert_eq!(db.read_commit_offset().await.unwrap(), offset - 1);

        // A step applied once the filter ended has no effect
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

/// A step stops after the record whose entry takes the entries it went
/// through to its bytes.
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

/// A step goes on from the key where the previous one stopped as the store
/// holds it: with the hierarchical key sorting, a key with a raw 0xff byte
/// doesn't keep its position once decoded.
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

/// A step doesn't delete the record that a write of the child put at the key
/// of a record that the child didn't keep.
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

/// A record whose entry can't be read is placed by its key, and a step drops
/// it if the child doesn't keep it.
#[test]
fn test_deferred_split_filter_unreadable_record() {
    simulate(async |stores| {
        let (left, right) = split_ranges();
        let db = stores.open(Encoder::Natural).await;
        let kept_key = key_in_range("kept-{}", &left);
        let other_key = key_in_range("other-{}", &right);
        for key in [&kept_key, &other_key] {
            // A truncated tag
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

/// A write of the child leaves a record whose entry can't be read to the
/// write, which fails on it.
#[test]
fn test_deferred_split_filter_child_write_fails_on_unreadable_record() {
    simulate(async |stores| {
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

/// A range scan that starts before the last step skips the records that the
/// step deletes, which its iterator still holds.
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
fn test_entry_partition_key_rejects_malformed_entry() {
    // A partition key of 5 bytes with one, then a varint without its end
    let truncated_partition_key = [(PARTITION_KEY_FIELD << 3 | 2) as u8, 5, b'a'];
    let truncated_other_field = [((PARTITION_KEY_FIELD + 1) << 3) as u8, 0xff];
    for entry in [&truncated_partition_key[..], &truncated_other_field[..]] {
        assert_eq!(entry_partition_key(entry), None, "{entry:?}");
    }
    let entry = oxia_proto::proto::StorageEntry {
        partition_key: Some(b"pk".to_vec()),
        ..Default::default()
    };
    assert_eq!(
        entry_partition_key(&entry.encode_to_vec()),
        Some(b"pk".as_slice())
    );
}

/// A write of the child's own terms drops the record it finds that the child
/// doesn't keep: it fails when the callback fails, and leaves the record.
#[test]
fn test_deferred_split_filter_child_write_fails_when_drop_callback_fails() {
    simulate(async |stores| {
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

#[test]
fn test_prefix_iterator_keeps_index_entry() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = WriteRequest {
            puts: vec![PutRequest {
                secondary_indexes: vec![index("idx", "x")],
                ..put("a", "v")
            }],
            ..WriteRequest::default()
        };
        write_with_callback(
            &db,
            &request,
            0,
            &mut crate::controller::lead::WrapperUpdateCallback::default(),
        )
        .await;
        let filter = DeferredSplitFilter {
            max_hash: u32::MAX,
            ..DeferredSplitFilter::default()
        };
        let mut it = db.key_prefix_iterator(b"__oxia/idx/", b"").unwrap();
        for (name, key, kept) in [
            ("entry-of-record", index_entry_key("idx", b"x", "a"), true),
            ("not-an-index-entry", b"a".to_vec(), true),
            ("missing-record", index_entry_key("idx", b"x", "b"), false),
            (
                "entry-not-of-record",
                index_entry_key("idx", b"y", "a"),
                false,
            ),
        ] {
            assert_eq!(
                it.keeps_index_entry(&filter, &key).await.unwrap(),
                kept,
                "{name}"
            );
        }
        drop(it);
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_get_fails_on_corrupted_record() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_raw(&db, b"a", &[0xff]).await;
        let filter = DeferredSplitFilter {
            max_hash: u32::MAX,
            ..DeferredSplitFilter::default()
        };
        db.set_deferred_split_filter(filter, None, 0).await.unwrap();
        for comparison in [KeyComparisonType::EQUAL, KeyComparisonType::FLOOR] {
            let err = get(&db, &get_request("a", comparison)).await.unwrap_err();
            assert!(
                matches!(err, DbError::CorruptedRecord { .. }),
                "{comparison:?}: {err}"
            );
        }
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_get_rejects_unknown_comparison() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        set_left_child_filter(&db).await;
        let request = GetRequest {
            key: b"a".to_vec(),
            comparison_type: buffa::EnumValue::from(99),
            ..GetRequest::default()
        };
        let err = get(&db, &request).await.unwrap_err();
        assert!(
            err.to_string().contains("unsupported comparison type"),
            "{err}"
        );
        db.close().await.unwrap();
    });
}

#[test]
fn test_kept_records_iterator_error() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let records = deferred_split_records("key-{:03}");
        put_deferred_split_records(&db, &records).await;
        set_left_child_filter(&db).await;
        assert_eq!(
            list(&db, &ListRequest::default()).await,
            kept_keys(&db, &records)
        );
        db.close().await.unwrap();
    });
}

/// A deferred filter that fails to be recorded isn't the database's, which
/// keeps its split filter.
#[test]
fn test_db_set_deferred_split_filter_fails_when_write_fails() {
    let mut failed = 0;
    for n in 1..=20 {
        failed += simulate_with_wal(async |stores| {
            let db = stores.open(Encoder::Natural).await;
            let split_filter = SplitFilter {
                max_hash: u32::MAX / 2,
                parent_term: 1,
                ..SplitFilter::default()
            };
            db.set_split_filter(split_filter, 0).await.unwrap();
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
                assert_eq!(db.split_filter(), Some(split_filter));
            }
            let _ = db.close().await;
            usize::from(result.is_err())
        });
    }
    assert!(failed > 0, "no write failed");
}

/// A record of the parent of a split, which the left child keeps or not.
struct DeferredSplitRecord {
    key: String,
    partition_key: Option<String>,
    kept: bool,
}

impl DeferredSplitRecord {
    fn put(&self, value: &str) -> PutRequest {
        PutRequest {
            partition_key: self.partition_key.as_ref().map(|pk| pk.as_bytes().to_vec()),
            ..put(&self.key, value)
        }
    }

    fn delete(&self) -> DeleteRequest {
        DeleteRequest {
            key: self.key.as_bytes().to_vec(),
            partition_key: self.partition_key.as_ref().map(|pk| pk.as_bytes().to_vec()),
            ..DeleteRequest::default()
        }
    }
}

const COMPARISONS: [KeyComparisonType; 5] = [
    KeyComparisonType::EQUAL,
    KeyComparisonType::FLOOR,
    KeyComparisonType::LOWER,
    KeyComparisonType::CEILING,
    KeyComparisonType::HIGHER,
];

/// A partition key whose hash is in `hash_range`.
pub(crate) fn partition_key_in(hash_range: &HashRange) -> String {
    key_in_range("pk-{}", hash_range)
}

/// The records of the keys that `format` gives, with its `{}` or `{:03}`
/// replaced by a number, half of which the left child keeps: one in three
/// has a partition key on the other side of its key, which places it.
fn deferred_split_records(format: &str) -> Vec<DeferredSplitRecord> {
    let (left, right) = split_ranges();
    (0..24)
        .map(|i| {
            let key = format
                .replace("{:03}", &format!("{i:03}"))
                .replace("{}", &i.to_string());
            let mut kept = is_hash_in_range(xxh332(key.as_bytes()), &left);
            let mut partition_key = None;
            if i % 3 == 2 {
                partition_key = Some(partition_key_in(if kept { &right } else { &left }));
                kept = !kept;
            }
            DeferredSplitRecord {
                key,
                partition_key,
                kept,
            }
        })
        .collect()
}

async fn put_deferred_split_records(db: &Db<SimFs>, records: &[DeferredSplitRecord]) {
    let request = WriteRequest {
        puts: records
            .iter()
            .map(|record| record.put(&format!("value-{}", record.key)))
            .collect(),
        ..WriteRequest::default()
    };
    write(db, &request, 0).await.unwrap();
}

/// The keys of the records that the left child keeps, in the order of the
/// shard.
fn kept_keys(db: &Db<SimFs>, records: &[DeferredSplitRecord]) -> Vec<String> {
    let mut keys: Vec<String> = records
        .iter()
        .filter(|record| record.kept)
        .map(|record| record.key.clone())
        .collect();
    sort_keys(db, &mut keys);
    keys
}

fn sort_keys(db: &Db<SimFs>, keys: &mut [String]) {
    keys.sort_by(|a, b| compare(db, a, b));
}

fn compare(db: &Db<SimFs>, a: &str, b: &str) -> Ordering {
    let (mut a_buf, mut b_buf) = (Vec::new(), Vec::new());
    db.raw_kv()
        .compare_keys(a.as_bytes(), b.as_bytes(), &mut a_buf, &mut b_buf)
}

pub(crate) async fn set_left_child_filter(db: &Db<SimFs>) {
    let (left, _) = split_ranges();
    let filter = DeferredSplitFilter {
        min_hash: left.min,
        max_hash: left.max,
        parent_term: 1,
        cursor: Vec::new(),
    };
    db.set_deferred_split_filter(filter, None, 0).await.unwrap();
}

/// The key that a get of `probe` with `comparison` finds among the sorted
/// `keys`, if any.
fn expected_get(
    db: &Db<SimFs>,
    keys: &[String],
    probe: &str,
    comparison: KeyComparisonType,
) -> Option<String> {
    let mut found = None;
    for key in keys {
        let order = compare(db, key, probe);
        match comparison {
            KeyComparisonType::EQUAL if order == Ordering::Equal => return Some(key.clone()),
            KeyComparisonType::FLOOR if order != Ordering::Greater => found = Some(key.clone()),
            KeyComparisonType::LOWER if order == Ordering::Less => found = Some(key.clone()),
            KeyComparisonType::CEILING if order != Ordering::Less => return Some(key.clone()),
            KeyComparisonType::HIGHER if order == Ordering::Greater => return Some(key.clone()),
            _ => {}
        }
    }
    found
}

fn get_request(key: &str, comparison: KeyComparisonType) -> GetRequest {
    GetRequest {
        key: key.into(),
        include_value: true,
        comparison_type: comparison.into(),
        ..GetRequest::default()
    }
}

/// The keys of the records that the database holds, whether it keeps them or
/// not, in the order of the shard.
async fn held_keys(db: &Db<SimFs>) -> Vec<String> {
    let mut it = db
        .raw_kv()
        .range_scan(b"", b"", IteratorOpts::NO_INTERNAL_KEYS)
        .await
        .unwrap();
    let mut keys = Vec::new();
    while it.is_valid() {
        keys.push(text(it.key()));
        it.next().await.unwrap();
    }
    keys
}

async fn write(
    db: &Db<SimFs>,
    request: &WriteRequest,
    offset: i64,
) -> Result<WriteResponse, DbError> {
    let bytes = request.encode_to_vec();
    let mut response = WriteResponse::default();
    db.process_write(
        WriteRequestView::decode_view(&bytes).unwrap(),
        offset,
        0,
        &mut NoOpCallback,
        &mut response,
    )
    .await?;
    Ok(response)
}

async fn write_with_callback(
    db: &Db<SimFs>,
    request: &WriteRequest,
    offset: i64,
    callback: &mut impl UpdateCallback,
) {
    let bytes = request.encode_to_vec();
    db.process_write(
        WriteRequestView::decode_view(&bytes).unwrap(),
        offset,
        0,
        callback,
        &mut WriteResponse::default(),
    )
    .await
    .unwrap();
}

/// The control request of a step of the deferred filter.
pub(crate) fn step_request(max_records: u32, max_bytes: u32) -> ControlRequest {
    ControlRequest {
        value: SplitFilterRequest {
            max_records,
            max_bytes,
            ..SplitFilterRequest::default()
        }
        .into(),
        ..ControlRequest::default()
    }
}

pub(crate) async fn control(
    db: &Db<SimFs>,
    request: &ControlRequest,
    offset: i64,
    callback: &mut impl UpdateCallback,
) -> Result<oxia_common::crc::Checksum, DbError> {
    let bytes = request.encode_to_vec();
    let view = oxia_proto::proto::ControlRequestView::decode_view(&bytes).unwrap();
    db.process_control_request(view, offset, 0, callback).await
}

/// Applies at `offset` a step of the deferred filter that goes through up to
/// `max_records` records, or `max_bytes` if not 0.
pub(crate) async fn apply_split_filter_step(
    db: &Db<SimFs>,
    offset: i64,
    max_records: u32,
    max_bytes: u32,
) {
    control(
        db,
        &step_request(max_records, max_bytes),
        offset,
        &mut NoOpCallback,
    )
    .await
    .unwrap();
}

/// The deferred filter of the child of a split that doesn't keep the record
/// at `key`.
fn filter_excluding(key: &str) -> DeferredSplitFilter {
    let (left, right) = split_ranges();
    let other = if is_hash_in_range(xxh332(key.as_bytes()), &left) {
        right
    } else {
        left
    };
    DeferredSplitFilter {
        min_hash: other.min,
        max_hash: other.max,
        parent_term: 1,
        cursor: Vec::new(),
    }
}
