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

//! The tests of the lists and range scans through the secondary indexes.

use oxia_key::url::path_escape;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRangeRequest, DeleteRequest, GetResponse, KeyComparisonType, PutRequest, Status,
};

use oxia_db::tests::sec_indexes::{found, get_request, got, scanned, scanned_record};
use oxia_db::tests::{index, put, puts};

use super::fixtures::{Lc, simulate};
use super::requests::{delete, indexed_puts, list_with, range_scan_with, read_one, scanned_keys};
use oxia_proto::io::oxia::proto::v1::{ListRequestView, RangeScanRequestView, WriteRequest};

#[compio::test]
async fn test_secondary_indices_list() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.write_and_wait(indexed_puts()).await.unwrap();

        assert_eq!(index_list(&lc, "my-idx", "1", "3").await, ["/b", "/c"]);
        assert!(index_list(&lc, "wrong-idx", "/a", "/d").await.is_empty());

        lc.write_and_wait(delete("/b")).await.unwrap();
        let keys = index_list(&lc, "my-idx", "0", "99999").await;
        assert_eq!(keys, ["/a", "/c", "/d", "/e"]);

        lc.write_and_wait(delete_range("/a", "/d")).await.unwrap();
        assert_eq!(index_list(&lc, "my-idx", "0", "99999").await, ["/d", "/e"]);
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_secondary_indices_range_scan() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.write_and_wait(indexed_puts()).await.unwrap();

        let results = index_range_scan(&lc, "my-idx", "1", "3").await;
        let records: Vec<_> = results
            .iter()
            .map(|r| {
                (
                    r.key.clone(),
                    r.value.clone(),
                    r.secondary_index_key.clone(),
                )
            })
            .collect();
        let record = |key: &str, value: &str| {
            let value = Some(value.as_bytes().to_vec());
            (Some(key.as_bytes().to_vec()), value.clone(), value)
        };
        assert_eq!(records, [record("/b", "1"), record("/c", "2")]);
        assert!(
            index_range_scan(&lc, "wrong-idx", "/a", "/d")
                .await
                .is_empty()
        );

        lc.write_and_wait(delete("/b")).await.unwrap();
        let keys = scanned_keys(index_range_scan(&lc, "my-idx", "0", "99999").await);
        assert_eq!(keys, ["/a", "/c", "/d", "/e"]);

        lc.write_and_wait(delete_range("/a", "/d")).await.unwrap();
        let keys = scanned_keys(index_range_scan(&lc, "my-idx", "0", "99999").await);
        assert_eq!(keys, ["/d", "/e"]);
        lc.close().await;
    })
    .await;
}

/// A range scan through an index that leaves the values out returns the
/// records with their versions and their secondary keys.
#[compio::test]
async fn test_secondary_index_range_scan_without_values() {
    simulate(async |env| {
        let lc = env.leader(1).await;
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
        lc.write_and_wait(write).await.unwrap();

        let request = RangeScanRequestView {
            start_inclusive: b"0",
            end_exclusive: b"2",
            secondary_index_name: Some(b"my-idx"),
            include_values: Some(false),
            ..RangeScanRequestView::default()
        };
        let records = range_scan_with(&lc, &request).await;
        let expected = [
            scanned_record("/b", "0", None),
            scanned_record("/a", "1", None),
        ];
        assert_eq!(scanned(&records), expected);
        assert!(records.iter().all(|record| record.version.is_set()));
        lc.close().await;
    })
    .await;
}

/// A range scan through an index reads the records as they were when it
/// started, like the entries of the index: a record deleted since, or moved
/// to another secondary key, comes as it was, with its entry.
#[compio::test]
async fn test_secondary_index_range_scan_returns_records_as_of_start() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.write_and_wait(indexed_puts()).await.unwrap();

        let request = RangeScanRequestView {
            start_inclusive: b"0",
            end_exclusive: b"9",
            secondary_index_name: Some(b"my-idx"),
            ..RangeScanRequestView::default()
        };
        let mut keys = Vec::new();
        lc.scan_each(&request, async |record: &GetResponse| {
            if keys.is_empty() {
                // Once the scan started
                let write = WriteRequest {
                    puts: vec![PutRequest {
                        secondary_indexes: vec![index("my-idx", "8")],
                        ..put("/c", "8")
                    }],
                    deletes: ["/b", "/e"]
                        .map(|key| DeleteRequest {
                            key: key.into(),
                            ..DeleteRequest::default()
                        })
                        .into(),
                    ..WriteRequest::default()
                };
                lc.write_and_wait(write).await.unwrap();
            }
            let key = String::from_utf8(record.key.clone().unwrap()).unwrap();
            assert_eq!(record.status, Status::OK, "{key}");
            assert_eq!(record.secondary_index_key, record.value, "{key}");
            keys.push(key);
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(keys, ["/a", "/b", "/c", "/d", "/e"]);
        lc.close().await;
    })
    .await;
}

/// A list through an index returns a record once for each of its entries in
/// the range, in the order of their secondary keys.
#[compio::test]
async fn test_secondary_indices_multiple_keys_for_same_idx() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let records = ["a", "b", "c", "d", "e"].map(|key| PutRequest {
            secondary_indexes: vec![index("idx", key), index("idx", &key.to_uppercase())],
            ..put(format!("/{key}"), "0")
        });
        lc.write_and_wait(puts(records.into())).await.unwrap();

        assert_eq!(index_list(&lc, "idx", "b", "d").await, ["/b", "/c"]);
        // Using alternate values on the same index
        assert_eq!(index_list(&lc, "idx", "B", "D").await, ["/b", "/c"]);
        // Repeated primary keys when multiple indexes
        let expected = ["/a", "/b", "/c", "/d", "/e", "/a", "/b", "/c", "/d", "/e"];
        assert_eq!(index_list(&lc, "idx", "A", "z").await, expected);

        lc.write_and_wait(delete("/b")).await.unwrap();
        let keys = index_list(&lc, "idx", "a", "z").await;
        assert_eq!(keys, ["/a", "/c", "/d", "/e"]);
        lc.close().await;
    })
    .await;
}

/// The secondary key is stored as the client gave it, so it can be empty or
/// hold the separator of the key of the record: neither changes which record
/// an entry points to, and a get through the index finds the records by those
/// secondary keys.
#[compio::test]
async fn test_secondary_indices_secondary_key_with_separator() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let mut sneaky = b"k1\x01".to_vec();
        path_escape(b"/not-a-real-key", &mut sneaky);
        let sneaky = String::from_utf8(sneaky).unwrap();
        let write = puts(vec![
            PutRequest {
                secondary_indexes: vec![index("my-idx", &sneaky)],
                ..put("/a", "0")
            },
            PutRequest {
                secondary_indexes: vec![index("my-idx", "")],
                ..put("/b", "1")
            },
        ]);
        lc.write_and_wait(write).await.unwrap();

        let list = ListRequestView {
            end_exclusive: b"\xff",
            secondary_index_name: Some(b"my-idx"),
            ..ListRequestView::default()
        };
        assert_eq!(list_with(&lc, &list).await, ["/b", "/a"]);
        // With their secondary keys, the empty one included
        let scan = RangeScanRequestView {
            end_exclusive: b"\xff",
            secondary_index_name: Some(b"my-idx"),
            ..RangeScanRequestView::default()
        };
        let records = range_scan_with(&lc, &scan).await;
        let expected = [
            scanned_record("/b", "", Some("1")),
            scanned_record("/a", &sneaky, Some("0")),
        ];
        assert_eq!(scanned(&records), expected);
        assert_eq!(records[0].secondary_index_key.as_deref(), Some(&b""[..]));
        for (secondary_key, key) in [(sneaky.as_str(), "/a"), ("", "/b")] {
            let get = get_request("my-idx", secondary_key, KeyComparisonType::EQUAL);
            let response = read_one(&lc, get).await;
            let expected = found(key, secondary_key);
            assert_eq!(got(&response), expected, "{secondary_key:?}");
        }
        lc.close().await;
    })
    .await;
}

async fn index_list(lc: &Lc, index: &str, start: &str, end: &str) -> Vec<String> {
    let request = ListRequestView {
        start_inclusive: start.as_bytes(),
        end_exclusive: end.as_bytes(),
        secondary_index_name: Some(index.as_bytes()),
        ..ListRequestView::default()
    };
    list_with(lc, &request).await
}

async fn index_range_scan(lc: &Lc, index: &str, start: &str, end: &str) -> Vec<GetResponse> {
    let request = RangeScanRequestView {
        start_inclusive: start.as_bytes(),
        end_exclusive: end.as_bytes(),
        secondary_index_name: Some(index.as_bytes()),
        ..RangeScanRequestView::default()
    };
    range_scan_with(lc, &request).await
}

fn delete_range(start: &str, end: &str) -> WriteRequest {
    WriteRequest {
        delete_ranges: vec![DeleteRangeRequest {
            start_inclusive: start.as_bytes().to_vec(),
            end_exclusive: end.as_bytes().to_vec(),
            ..DeleteRangeRequest::default()
        }],
        ..WriteRequest::default()
    }
}
