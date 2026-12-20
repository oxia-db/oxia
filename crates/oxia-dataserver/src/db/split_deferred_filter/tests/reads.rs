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
use oxia_common::hash::xxh332;
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, KeyComparisonType, ListRequest, ListRequestView, PutRequest, RangeScanRequest,
    Status, WriteRequest,
};

use super::super::split_deferred_filter::*;
use super::fixtures::*;
use crate::db::DbError;
use crate::db::split_filter::is_hash_in_range;
use crate::db::split_filter::tests::{index_entry_key, split_ranges};
use crate::db::tests::{
    assert_read_failures, entry_of, get, index, list, put, put_raw, range_scan, simulate, text,
};

#[test]
fn test_deferred_split_filter_reads() {
    for (encoder, format) in [
        (Encoder::Natural, "key-{:03}"),
        (Encoder::Hierarchical, "/a/key-{:03}"),
        (Encoder::Hierarchical, "/a/{}/b"),
    ] {
        simulate(async move |stores| {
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
    simulate(async move |stores| {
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
    simulate(async move |stores| {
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
fn test_entry_partition_key_rejects_malformed_entry() {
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

#[test]
fn test_prefix_iterator_keeps_index_entry() {
    simulate(async move |stores| {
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
        assert!(
            !it.keeps_index_entry(&filter_excluding("a"), &index_entry_key("idx", b"x", "a"))
                .await
                .unwrap()
        );
        drop(it);
        db.close().await.unwrap();
    });
}

#[test]
fn test_deferred_split_filter_get_fails_on_corrupted_record() {
    simulate(async move |stores| {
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
    simulate(async move |stores| {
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
    simulate(async move |stores| {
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

#[test]
fn test_prefix_iterator_keeps_index_entry_fails_when_record_read_fails() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        for i in 0..300 {
            put_raw(
                &db,
                format!("k-{i:03}").as_bytes(),
                &entry_of(&"v".repeat(100)),
            )
            .await;
        }
        let request = WriteRequest {
            puts: vec![PutRequest {
                secondary_indexes: vec![index("idx", "x")],
                ..put("k-150a", "v")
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
        db.close().await.unwrap();

        let filter = DeferredSplitFilter {
            max_hash: u32::MAX,
            ..DeferredSplitFilter::default()
        };
        let key = index_entry_key("idx", b"x", "k-150a");
        assert_read_failures(&stores, async |db| {
            let mut it = db.key_prefix_iterator(b"__oxia/idx/", b"").unwrap();
            it.keeps_index_entry(&filter, &key).await
        })
        .await;
    });
}

#[test]
fn test_deferred_split_filter_get_fails_when_read_fails() {
    let (left, right) = split_ranges();
    let range = if is_hash_in_range(xxh332(b"a"), &left) {
        left
    } else {
        right
    };
    let keys: Vec<String> = (0..)
        .map(|i| format!("k-{i:04}"))
        .filter(|key| is_hash_in_range(xxh332(key.as_bytes()), &range))
        .take(300)
        .collect();
    let probe = keys[150].clone();
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        db.set_deferred_split_filter(filter_excluding("a"), None, 0)
            .await
            .unwrap();
        for key in &keys {
            put_raw(&db, key.as_bytes(), &entry_of(&"v".repeat(100))).await;
        }
        db.kv.flush().await.unwrap();
        db.close().await.unwrap();

        for comparison in [
            KeyComparisonType::EQUAL,
            KeyComparisonType::FLOOR,
            KeyComparisonType::CEILING,
        ] {
            let request = get_request(&probe, comparison);
            assert_read_failures(&stores, async |db| {
                let response = get(db, &request).await?;
                Ok(response.status)
            })
            .await;
        }
    });
}

#[test]
fn test_kept_records_iterator_fails_when_value_read_fails() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        set_left_child_filter(&db).await;
        for i in 0..300 {
            put_raw(
                &db,
                format!("k-{i:03}").as_bytes(),
                &entry_of(&"v".repeat(100)),
            )
            .await;
        }
        db.kv.flush().await.unwrap();
        db.close().await.unwrap();

        let bytes = ListRequest::default().encode_to_vec();
        let view = ListRequestView::decode_view(&bytes).unwrap();
        assert_read_failures(&stores, async |db| {
            let mut it = db.list(&view).await?;
            let mut keys = Vec::new();
            while it.is_valid() {
                keys.push(text(it.key()));
                it.next().await?;
            }
            Ok(keys)
        })
        .await;
    });
}
