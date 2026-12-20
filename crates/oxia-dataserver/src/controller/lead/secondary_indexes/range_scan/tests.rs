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

#![cfg_attr(target_env = "msvc", allow(dead_code, unused_imports))]

use oxia_proto::io::oxia::proto::v1::RangeScanRequestView;
use oxia_proto::io::oxia::proto::v1::Status;

use buffa::{Message, MessageView};
use oxia_common::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRangeRequest, PutRequest, RangeScanRequest, WriteRequest,
};
use roble::sim::SimFs;

use super::*;
use crate::controller::lead::secondary_indexes::tests::*;
use crate::controller::lead::secondary_indexes::write::*;
use crate::controller::lead::tests::session_of;
use crate::db::Db;
use crate::db::tests::{index, put, puts, simulate, status, text, write_with};

/// A range scan through an index returns the records whose secondary key is
/// in its range, in the order of their secondary keys, with them, until the
/// records are deleted, one by one or by a range.
#[test]
fn test_secondary_indices_range_scan() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let mut callback = WrapperUpdateCallback::default();
        write_with(&db, &indexed_puts("my-idx"), 0, 0, &mut callback)
            .await
            .unwrap();
        let scan = async |db: &Db<SimFs>, start, end| {
            let records = scan_index(db, &scan_request(Some("my-idx"), start, end, false)).await;
            scanned(&records)
        };
        let record = |key, i| scanned_record(key, i, Some(i));

        let expected = [record("/b", "1"), record("/c", "2")];
        assert_eq!(scan(&db, "1", "3").await, expected);
        let wrong_index = scan_request(Some("wrong-idx"), "/a", "/d", false);
        assert!(scan_index(&db, &wrong_index).await.is_empty());

        // Individual delete
        write_with(&db, &deletes(&[b"/b"]), 1, 0, &mut callback)
            .await
            .unwrap();
        let expected = [
            record("/a", "0"),
            record("/c", "2"),
            record("/d", "3"),
            record("/e", "4"),
        ];
        assert_eq!(scan(&db, "0", "99999").await, expected);

        // Range delete
        let delete_range = WriteRequest {
            delete_ranges: vec![DeleteRangeRequest {
                start_inclusive: b"/a".to_vec(),
                end_exclusive: b"/d".to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        };
        write_with(&db, &delete_range, 2, 0, &mut callback)
            .await
            .unwrap();
        let expected = [record("/d", "3"), record("/e", "4")];
        assert_eq!(scan(&db, "0", "99999").await, expected);
        db.close().await.unwrap();
    });
}

/// A range scan that leaves the values out returns the records with their
/// versions and their secondary keys.
#[test]
fn test_secondary_index_range_scan_without_values() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let write = puts(vec![
            PutRequest {
                secondary_indexes: vec![index("my-idx", "1")],
                ..put("/a", "0")
            },
            PutRequest {
                secondary_indexes: vec![index("my-idx", "0")],
                ..put("/b", "1")
            },
        ]);
        write_with(&db, &write, 0, 0, &mut WrapperUpdateCallback::default())
            .await
            .unwrap();

        let request = RangeScanRequest {
            include_values: Some(false),
            ..scan_request(Some("my-idx"), "0", "2", false)
        };
        let records = scan_index(&db, &request).await;
        let expected = [
            scanned_record("/b", "0", None),
            scanned_record("/a", "1", None),
        ];
        assert_eq!(scanned(&records), expected);
        assert!(records.iter().all(|record| record.version.is_set()));
        db.close().await.unwrap();
    });
}

/// A range scan through an index reads the records as they were when it
/// started, like the entries of the index: a record deleted since, or moved
/// to another secondary key, comes as it was, with its entry.
#[test]
fn test_secondary_index_range_scan_returns_records_as_of_start() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let mut callback = WrapperUpdateCallback::default();
        write_with(&db, &indexed_puts("my-idx"), 0, 0, &mut callback)
            .await
            .unwrap();

        let bytes = scan_request(Some("my-idx"), "0", "9", false).encode_to_vec();
        let view = RangeScanRequestView::decode_view(&bytes).unwrap();
        let mut it = secondary_index_range_scan(&db, &view).await.unwrap();
        // Once the scan started
        let write = WriteRequest {
            puts: vec![PutRequest {
                secondary_indexes: vec![index("my-idx", "8")],
                ..put("/c", "8")
            }],
            ..deletes(&[b"/b", b"/e"])
        };
        write_with(&db, &write, 1, 0, &mut callback).await.unwrap();
        let mut keys = Vec::new();
        while it.is_valid() {
            let record = it.record();
            assert_eq!(status(record.status), Status::OK, "{}", text(it.key()));
            assert_eq!(
                record.value,
                record.secondary_index_key,
                "{}",
                text(it.key())
            );
            keys.push(text(it.key()));
            it.next().await.unwrap();
        }
        assert_eq!(keys, ["/a", "/b", "/c", "/d", "/e"]);
        drop(it);
        db.close().await.unwrap();
    });
}

/// Without FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP, the end of a session
/// deletes its ephemeral records but leaves the entries of their indexes, and
/// no write deletes them later: a list returns their keys, and a range scan
/// skips them. The session is the key of the session that the session manager
/// writes, without the manager.
#[test]
fn test_secondary_index_range_scan_skips_leaked_entries() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let mut callback = WrapperUpdateCallback::default();
        let session = session_of(SESSION_ID);
        write_with(&db, &puts(vec![put(&session, "")]), 0, 0, &mut callback)
            .await
            .unwrap();
        let write = puts(vec![
            PutRequest {
                session_id: Some(SESSION_ID),
                secondary_indexes: vec![index("my-idx", "0")],
                ..put("/ephemeral", "0")
            },
            PutRequest {
                secondary_indexes: vec![index("my-idx", "1")],
                ..put("/persistent", "1")
            },
        ]);
        write_with(&db, &write, 1, 0, &mut callback).await.unwrap();
        write_with(&db, &deletes(&[&session]), 2, 0, &mut callback)
            .await
            .unwrap();

        // The index still lists the record of the ended session
        let list = list_request(Some("my-idx"), "0", "9", false);
        assert_eq!(list_index(&db, &list).await, ["/ephemeral", "/persistent"]);
        let records = scan_index(&db, &scan_request(Some("my-idx"), "0", "9", false)).await;
        let expected = [scanned_record("/persistent", "1", Some("1"))];
        assert_eq!(scanned(&records), expected);
        assert_eq!(status(records[0].status), Status::OK);
        db.close().await.unwrap();
    });
}

/// A range scan through an index is on the record of an entry: its key is the
/// key of the record, not the one of the entry.
#[test]
fn test_secondary_index_range_scan_iterator_key_is_primary_key() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let write = puts(vec![PutRequest {
            secondary_indexes: vec![index("idx", "s")],
            ..put("/a", "v")
        }]);
        write_with(&db, &write, 0, 0, &mut WrapperUpdateCallback::default())
            .await
            .unwrap();

        let bytes = scan_request(Some("idx"), "a", "z", false).encode_to_vec();
        let view = RangeScanRequestView::decode_view(&bytes).unwrap();
        let mut it = secondary_index_range_scan(&db, &view).await.unwrap();
        assert!(it.is_valid());
        assert_eq!(it.key(), b"/a");
        assert!(!it.next().await.unwrap());
        assert!(!it.is_valid());
        drop(it);
        db.close().await.unwrap();
    });
}
