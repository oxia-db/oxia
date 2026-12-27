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

use crate::Shard;
use crate::state::leader::session::tests::{close_session, create_session};
use oxia_db::tests::sec_indexes::{found, get_request, got, scanned, scanned_record};
use oxia_db::tests::{index, put, puts};

use super::fixtures::{Lc, simulate};
use super::requests::{delete, indexed_puts, list_with, range_scan_with, read_one, scanned_keys};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{ListRequestView, RangeScanRequestView, WriteRequest};
use oxia_proto::replication::Feature;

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
        lc.close().await.unwrap();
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
        lc.close().await.unwrap();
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
        lc.close().await.unwrap();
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
        lc.close().await.unwrap();
    })
    .await;
}

/// Without FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP, the end of a session
/// deletes its ephemeral records but leaves the entries of their indexes, and
/// no write deletes them later: a list returns their keys, and a range scan
/// skips them.
#[compio::test]
async fn test_secondary_index_range_scan_skips_leaked_entries() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let session_id = create_session(&lc, 5000).await.unwrap();
        let write = puts(vec![
            PutRequest {
                session_id: Some(session_id),
                secondary_indexes: vec![index("my-idx", "0")],
                ..put("/ephemeral", "0")
            },
            PutRequest {
                secondary_indexes: vec![index("my-idx", "1")],
                ..put("/persistent", "1")
            },
        ]);
        lc.write_and_wait(write).await.unwrap();
        close_session(&lc, session_id).await.unwrap();

        // The index still lists the record of the ended session
        let keys = index_list(&lc, "my-idx", "0", "9").await;
        assert_eq!(keys, ["/ephemeral", "/persistent"]);
        let records = index_range_scan(&lc, "my-idx", "0", "9").await;
        let expected = [scanned_record("/persistent", "1", Some("1"))];
        assert_eq!(scanned(&records), expected);
        assert_eq!(records[0].status, Status::OK);
        lc.close().await.unwrap();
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
        lc.close().await.unwrap();
    })
    .await;
}

/// Every record is indexed by its own key, so a list or a range scan through
/// the index returns the same records as on the keys, in either key sorting.
/// The hierarchical sorting groups the entries of an index by level, and
/// other internal keys sort between the groups: here, the entries of a second
/// index, and the shadow key of the ephemeral record. Most ranges go from a
/// level to another, and some start or end on "/", or end on a key ending in
/// "//", like the ranges of the children of a key.
#[compio::test]
async fn test_secondary_indices_list_follows_key_sorting() {
    let keys = [
        "a", "b", "a/b", "b/c", "/", "/a", "/b", "/a/b", "a/b/c", "/a/b/c",
    ];
    let ephemeral = "b";
    let ranges = [
        ("a", "b/d"),
        ("", "/a/b"),
        ("/c", "a/b/d"),
        ("c", "/"),
        ("/", "//"),
        ("/a/", "/a//"),
        ("a/", "c"),
        ("", "z"),
        ("b", "a"),
    ];
    for key_sorting in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async |env| {
            let lc = env.leader_with(key_sorting, &[]).await;
            let session_id = create_session(&lc, 60_000).await.unwrap();
            let records = keys.map(|key| PutRequest {
                session_id: (key == ephemeral).then_some(session_id),
                secondary_indexes: vec![index("idx", key), index("other", key)],
                ..put(key, key)
            });
            lc.write_and_wait(puts(records.into())).await.unwrap();

            let list = async |start: &str, end: &str, index: Option<&str>| {
                let request = ListRequestView {
                    start_inclusive: start.as_bytes(),
                    end_exclusive: end.as_bytes(),
                    secondary_index_name: index.map(str::as_bytes),
                    ..ListRequestView::default()
                };
                list_with(&lc, &request).await
            };
            let scan = async |start: &str, end: &str, index: Option<&str>| {
                let request = RangeScanRequestView {
                    start_inclusive: start.as_bytes(),
                    end_exclusive: end.as_bytes(),
                    secondary_index_name: index.map(str::as_bytes),
                    ..RangeScanRequestView::default()
                };
                let records = range_scan_with(&lc, &request).await;
                // Each record has its key as value
                assert!(records.iter().all(|record| record.key == record.value));
                scanned_keys(records)
            };

            for (start, end) in ranges {
                let context = format!("{key_sorting:?} [{start:?}, {end:?})");
                let of_keys = list(start, end, None).await;
                let through_index = list(start, end, Some("idx")).await;
                assert_eq!(through_index, of_keys, "List {context}");
                let of_keys = scan(start, end, None).await;
                let through_index = scan(start, end, Some("idx")).await;
                assert_eq!(through_index, of_keys, "RangeScan {context}");
            }

            // A range through an index ends before its first entry when the
            // end key is empty, while on the keys an empty end key means no
            // upper bound
            for start in ["", "a", "/"] {
                assert!(list(start, "", Some("idx")).await.is_empty(), "{start:?}");
                assert!(scan(start, "", Some("idx")).await.is_empty(), "{start:?}");
            }
            lc.close().await.unwrap();
        })
        .await;
    }
}

/// A range through an index with an inclusive end returns the records of the
/// range without its end, followed by the records whose secondary key is the
/// end, unless the start is after the end. The secondary keys aren't unique,
/// and many extend others: with a byte below '~', like "k-12" for "k-1", with
/// the separator of the entries of the indexes, or with a byte below it. None
/// of them may come with the records of the end, in either key sorting, nor
/// may the entries of another index or the shadow key of an ephemeral record,
/// which the hierarchical sorting puts between the levels of the entries. On
/// the keys, a range with an inclusive end returns the record of the end too.
#[compio::test]
async fn test_secondary_index_list_and_range_scan_end_inclusive() {
    let secondary_keys = [
        "k-1", "k-12", "k-1:a", "k-1_b", "k-1~", "k-1\x00", "k-1\x01", "k-1\x01x", "k-0", "k-2",
        "", "/", "//", "a/b", "a/b/c", "a//", "/a", "/a//", "z",
    ];
    let bounds: Vec<&str> = secondary_keys
        .into_iter()
        .chain(["k", "k-1~~", "a/", "~"])
        .collect();
    // Two records for each secondary key. An entry of an index has the
    // escaped key of its record, so the record with a '/' in its key comes
    // first
    let records: Vec<(String, &str)> = (secondary_keys.iter().enumerate())
        .flat_map(|(i, &secondary_key)| {
            [format!("p-{i:02}"), format!("p/{i:02}")].map(|key| (key, secondary_key))
        })
        .collect();
    let ephemeral = &records[0].0;
    // Records without an index, with keys that end in "//" or extend others
    let unindexed = ["q/", "q//", "q-1", "q-1\x00"];
    let primary_bounds: Vec<&str> = unindexed
        .into_iter()
        .chain(["p-00", "p-05", "p/00", "p/05~", "p", "q", "r"])
        .collect();

    for key_sorting in [Encoder::Natural, Encoder::Hierarchical] {
        let compare_keys = |a: &str, b: &str| {
            let (mut a_buf, mut b_buf) = (Vec::new(), Vec::new());
            let a = key_sorting.encode(a.as_bytes(), &mut a_buf);
            a.cmp(key_sorting.encode(b.as_bytes(), &mut b_buf))
        };
        simulate(async |env| {
            let features = [Feature::FEATURE_RANGE_END_INCLUSIVE];
            let lc = env.leader_with(key_sorting, &features).await;
            let session_id = create_session(&lc, 60_000).await.unwrap();
            let indexed = records.iter().map(|(key, secondary_key)| PutRequest {
                session_id: (key == ephemeral).then_some(session_id),
                secondary_indexes: vec![index("idx", secondary_key), index("other", secondary_key)],
                ..put(key, key)
            });
            let all = indexed.chain(unindexed.map(|key| put(key, key))).collect();
            lc.write_and_wait(puts(all)).await.unwrap();

            let list = async |index: Option<&str>, start: &str, end: &str, end_inclusive| {
                let request = ListRequestView {
                    start_inclusive: start.as_bytes(),
                    end_exclusive: end.as_bytes(),
                    secondary_index_name: index.map(str::as_bytes),
                    end_inclusive,
                    ..ListRequestView::default()
                };
                list_with(&lc, &request).await
            };
            let scan = async |index: Option<&str>, start: &str, end: &str, end_inclusive| {
                let request = RangeScanRequestView {
                    start_inclusive: start.as_bytes(),
                    end_exclusive: end.as_bytes(),
                    secondary_index_name: index.map(str::as_bytes),
                    end_inclusive,
                    ..RangeScanRequestView::default()
                };
                scanned(&range_scan_with(&lc, &request).await)
            };

            // The records in the order of their entries in the index: for the
            // keys that no other key extends with a byte up to the separator,
            // and that don't end in "//", which the hierarchical sorting puts
            // one level after the key, it's the order of the secondary keys
            let escaped = |key: &str| {
                let mut escaped = Vec::new();
                path_escape(key.as_bytes(), &mut escaped);
                escaped
            };
            let mut ordered = records.clone();
            ordered.sort_by(|(a, a_secondary_key), (b, b_secondary_key)| {
                let by_secondary_key = compare_keys(a_secondary_key, b_secondary_key);
                by_secondary_key.then_with(|| escaped(a).cmp(&escaped(b)))
            });
            let plain = |key: &str| !key.contains(['\x00', '\x01']) && !key.ends_with("//");

            let idx = Some("idx");
            // The point lookup of the motivation: none of the keys that extend
            // "k-1" comes with it
            assert_eq!(list(idx, "k-1", "k-1", true).await, ["p/00", "p-00"]);
            assert!(list(idx, "k-1", "k-1", false).await.is_empty());

            for &start in &bounds {
                for &end in &bounds {
                    let context = format!("{key_sorting:?} [{start:?}, {end:?}]");
                    let mut expected = list(idx, start, end, false).await;
                    let mut expected_scan = scan(idx, start, end, false).await;
                    if compare_keys(start, end).is_le() {
                        for (key, secondary_key) in &ordered {
                            if *secondary_key == end {
                                expected.push(key.clone());
                                expected_scan.push(scanned_record(key, end, Some(key)));
                            }
                        }
                    }
                    let listed = list(idx, start, end, true).await;
                    assert_eq!(listed, expected, "List {context}");
                    let scanned = scan(idx, start, end, true).await;
                    assert_eq!(scanned, expected_scan, "RangeScan {context}");

                    if !plain(start) || !plain(end) {
                        continue;
                    }
                    // Through the plain keys, the range is the one of the key
                    // sorting
                    let in_range: Vec<&String> = (ordered.iter())
                        .filter(|(_, secondary_key)| {
                            plain(secondary_key)
                                && compare_keys(start, secondary_key).is_le()
                                && compare_keys(secondary_key, end).is_le()
                        })
                        .map(|(key, _)| key)
                        .collect();
                    let secondary_key_of =
                        |key: &String| records.iter().find(|(k, _)| k == key).unwrap().1;
                    let listed_plain: Vec<&String> = (listed.iter())
                        .filter(|key| plain(secondary_key_of(key)))
                        .collect();
                    assert_eq!(listed_plain, in_range, "List {context} of the plain keys");
                }
            }

            // On the keys, the end is a key like any other
            let stored = |key: &str| {
                unindexed.contains(&key) || records.iter().any(|(stored, _)| stored == key)
            };
            for &start in &primary_bounds {
                for &end in &primary_bounds {
                    let context = format!("{key_sorting:?} [{start:?}, {end:?}]");
                    let mut expected = list(None, start, end, false).await;
                    let mut expected_scan = scan(None, start, end, false).await;
                    if compare_keys(start, end).is_le() && stored(end) {
                        expected.push(end.to_owned());
                        expected_scan.push(scanned_record(end, "", Some(end)));
                    }
                    let listed = list(None, start, end, true).await;
                    assert_eq!(listed, expected, "List {context}");
                    let scanned = scan(None, start, end, true).await;
                    assert_eq!(scanned, expected_scan, "RangeScan {context}");
                }
            }
            // With an inclusive end, an empty end is the empty key, not an
            // open end
            assert!(list(None, "", "", true).await.is_empty());
            assert!(scan(None, "", "", true).await.is_empty());
            lc.close().await.unwrap();
        })
        .await;
    }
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
        lc.close().await.unwrap();
    })
    .await;
}

/// The end of a session deletes the entries of the indexes of its ephemeral
/// records with FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP. Without it, the
/// end is applied as by the servers that don't support the feature, which
/// leave the entries: otherwise the replicas of a mixed ensemble would
/// diverge.
#[compio::test]
async fn test_secondary_indices_session_end() {
    let cases: [(&[Feature], &[&str], &[&str]); 2] = [
        (
            &[Feature::FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP],
            &["/persistent"],
            &[],
        ),
        (&[], &["/ephemeral", "/persistent"], &["/ephemeral"]),
    ];
    for (features, expected_my_idx, expected_other_idx) in cases {
        simulate(async |env| {
            let lc = env.leader_with(Encoder::Hierarchical, features).await;
            let session_id = create_session(&lc, 5000).await.unwrap();
            let write = puts(vec![
                PutRequest {
                    session_id: Some(session_id),
                    secondary_indexes: vec![index("my-idx", "0"), index("other-idx", "0")],
                    ..put("/ephemeral", "0")
                },
                PutRequest {
                    secondary_indexes: vec![index("my-idx", "1")],
                    ..put("/persistent", "1")
                },
            ]);
            lc.write_and_wait(write).await.unwrap();
            close_session(&lc, session_id).await.unwrap();
            assert_eq!(lc.value_of(b"/ephemeral").await, None);

            let list_index = async |name: &str| {
                let request = ListRequestView {
                    end_exclusive: b"\xff",
                    secondary_index_name: Some(name.as_bytes()),
                    ..ListRequestView::default()
                };
                list_with(&lc, &request).await
            };
            let listed = list_index("my-idx").await;
            assert_eq!(listed, expected_my_idx, "{features:?}");
            let listed = list_index("other-idx").await;
            assert_eq!(listed, expected_other_idx, "{features:?}");
            lc.close().await.unwrap();
        })
        .await;
    }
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
