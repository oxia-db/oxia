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

use oxia_db::DbError;
use oxia_key::url::path_escape;
use oxia_proto::io::oxia::proto::v1::GetResponse;
use oxia_proto::io::oxia::proto::v1::KeyComparisonType;
use oxia_proto::io::oxia::proto::v1::Status;

use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{DeleteRangeRequest, PutRequest, WriteRequest};

use crate::controller::lead::secondary_indexes::tests::*;
use crate::controller::lead::secondary_indexes::write::*;
use crate::controller::lead::tests::{new_kv, put_records};
use oxia_db::tests::session_of;
use oxia_rt::Runtime;

use oxia_db::tests::{
    Stores, index, list, put, put_statuses, puts, range_scan, simulate, text, write_with,
};

/// A list through an index returns the keys of the records whose secondary
/// key is in its range, until they are deleted, one by one or by a range.
#[test]
fn test_secondary_indices_list() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let mut callback = WrapperUpdateCallback::default();
        write_with(&db, &indexed_puts("my-idx"), 0, 0, &mut callback)
            .await
            .unwrap();
        let list = |start, end| list_request(Some("my-idx"), start, end, false);

        assert_eq!(list_index(&db, &list("1", "3")).await, ["/b", "/c"]);
        let wrong_index = list_request(Some("wrong-idx"), "/a", "/d", false);
        assert!(list_index(&db, &wrong_index).await.is_empty());

        // Individual delete
        write_with(&db, &deletes(&[b"/b"]), 1, 0, &mut callback)
            .await
            .unwrap();
        let listed = list_index(&db, &list("0", "99999")).await;
        assert_eq!(listed, ["/a", "/c", "/d", "/e"]);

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
        assert_eq!(list_index(&db, &list("0", "99999")).await, ["/d", "/e"]);
        db.close().await.unwrap();
    });
}

/// A list returns a record once for each of its entries in the range, in the
/// order of their secondary keys.
#[test]
fn test_secondary_indices_multiple_keys_for_same_idx() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let mut callback = WrapperUpdateCallback::default();
        let records = ["a", "b", "c", "d", "e"].map(|key| PutRequest {
            secondary_indexes: vec![index("idx", key), index("idx", &key.to_uppercase())],
            ..put(format!("/{key}"), "0")
        });
        write_with(&db, &puts(records.into()), 0, 0, &mut callback)
            .await
            .unwrap();
        let list = |start, end| list_request(Some("idx"), start, end, false);

        assert_eq!(list_index(&db, &list("b", "d")).await, ["/b", "/c"]);
        // Using alternate values on the same index
        assert_eq!(list_index(&db, &list("B", "D")).await, ["/b", "/c"]);
        // Repeated primary keys when multiple indexes
        let listed = list_index(&db, &list("A", "z")).await;
        let expected = ["/a", "/b", "/c", "/d", "/e", "/a", "/b", "/c", "/d", "/e"];
        assert_eq!(listed, expected);

        write_with(&db, &deletes(&[b"/b"]), 1, 0, &mut callback)
            .await
            .unwrap();
        let listed = list_index(&db, &list("a", "z")).await;
        assert_eq!(listed, ["/a", "/c", "/d", "/e"]);
        db.close().await.unwrap();
    });
}

/// The secondary key is stored as the client gave it, so it can be empty or
/// hold the separator of the key of the record: neither changes which record
/// an entry points to, and a get through the index finds the records by those
/// secondary keys.
#[test]
fn test_secondary_indices_secondary_key_with_separator() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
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
        write_with(&db, &write, 0, 0, &mut WrapperUpdateCallback::default())
            .await
            .unwrap();

        let list = list_request(Some("my-idx"), "", b"\xff", false);
        assert_eq!(list_index(&db, &list).await, ["/b", "/a"]);
        // With their secondary keys, the empty one included
        let scan = scan_request(Some("my-idx"), "", b"\xff", false);
        let expected = [
            scanned_record("/b", "", Some("1")),
            scanned_record("/a", &sneaky, Some("0")),
        ];
        assert_eq!(scanned(&scan_index(&db, &scan).await), expected);
        for (secondary_key, key) in [(sneaky.as_str(), "/a"), ("", "/b")] {
            let request = get_request("my-idx", secondary_key, KeyComparisonType::EQUAL);
            let response = get_index(&db, &request).await.unwrap();
            assert_eq!(
                got(&response),
                found(key, secondary_key),
                "{secondary_key:?}"
            );
        }
        db.close().await.unwrap();
    });
}

/// Every record is indexed by its own key, so a list or a range scan through
/// the index returns the same records as one of the keys, in either key
/// sorting. The hierarchical sorting groups the entries of an index by level,
/// and other internal keys sort between the groups: here, the entries of a
/// second index, and the shadow key of the ephemeral record. Most ranges go
/// from a level to another, and some start or end on "/", or end on a key
/// ending in "//", like the ranges of the children of a key. The session is
/// the key of the session that the session manager writes, without the
/// manager.
#[test]
fn test_secondary_indices_list_follows_key_sorting() {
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
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async move |stores| {
            let db = stores.open(encoder).await;
            let mut callback = WrapperUpdateCallback::default();
            let session = session_of(SESSION_ID);
            write_with(&db, &puts(vec![put(&session, "")]), 0, 0, &mut callback)
                .await
                .unwrap();
            let records = keys.map(|key| PutRequest {
                session_id: (key == ephemeral).then_some(SESSION_ID),
                secondary_indexes: vec![index("idx", key), index("other", key)],
                ..put(key, key)
            });
            let response = write_with(&db, &puts(records.into()), 1, 0, &mut callback)
                .await
                .unwrap();
            assert_eq!(put_statuses(&response), [Status::OK; 10]);

            for (start, end) in ranges {
                let context = format!("{encoder:?} [{start:?}, {end:?})");
                let listed = list(&db, &list_request(None, start, end, false)).await;
                let through_index = list_request(Some("idx"), start, end, false);
                assert_eq!(
                    list_index(&db, &through_index).await,
                    listed,
                    "List {context}"
                );

                let scanned_keys = |records: &[GetResponse]| {
                    let records = scanned(records).into_iter();
                    // Each record has its key as value
                    let key_of = |(key, _, value): (String, String, Option<String>)| {
                        assert_eq!(Some(&key), value.as_ref(), "{context}");
                        key
                    };
                    records.map(key_of).collect::<Vec<_>>()
                };
                let records = range_scan(&db, &scan_request(None, start, end, false)).await;
                let through_index = scan_request(Some("idx"), start, end, false);
                let records_through_index = scan_index(&db, &through_index).await;
                let expected = scanned_keys(&records);
                assert_eq!(
                    scanned_keys(&records_through_index),
                    expected,
                    "RangeScan {context}"
                );
            }

            // A range through an index ends before its first entry when the
            // end key is empty, while on the keys an empty end key means no
            // upper bound
            for start in ["", "a", "/"] {
                let list = list_request(Some("idx"), start, "", false);
                assert!(list_index(&db, &list).await.is_empty(), "{start:?}");
                let scan = scan_request(Some("idx"), start, "", false);
                assert!(scan_index(&db, &scan).await.is_empty(), "{start:?}");
            }
            db.close().await.unwrap();
        });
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
/// The session is the key of the session that the session manager writes,
/// without the manager.
#[test]
fn test_secondary_index_list_and_range_scan_end_inclusive() {
    Runtime::block_on_compio(|runtime| async move {
        let secondary_keys = [
            "k-1", "k-12", "k-1:a", "k-1_b", "k-1~", "k-1\x00", "k-1\x01", "k-1\x01x", "k-0",
            "k-2", "", "/", "//", "a/b", "a/b/c", "a//", "/a", "/a//", "z",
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

        for encoder in [Encoder::Natural, Encoder::Hierarchical] {
            let compare_keys = |a: &str, b: &str| {
                let (mut a_buf, mut b_buf) = (Vec::new(), Vec::new());
                let a = encoder.encode(a.as_bytes(), &mut a_buf);
                a.cmp(encoder.encode(b.as_bytes(), &mut b_buf))
            };
            {
                let stores = Stores::new(runtime.clone(), false);
                let db = stores.open(encoder).await;
                let mut callback = WrapperUpdateCallback::default();
                let session = session_of(SESSION_ID);
                write_with(&db, &puts(vec![put(&session, "")]), 0, 0, &mut callback)
                    .await
                    .unwrap();
                let indexed = records.iter().map(|(key, secondary_key)| PutRequest {
                    session_id: (key == ephemeral).then_some(SESSION_ID),
                    secondary_indexes: vec![
                        index("idx", secondary_key),
                        index("other", secondary_key),
                    ],
                    ..put(key, key)
                });
                let all = indexed.chain(unindexed.map(|key| put(key, key))).collect();
                let response = write_with(&db, &puts(all), 1, 0, &mut callback)
                    .await
                    .unwrap();
                assert!(
                    put_statuses(&response)
                        .iter()
                        .all(|&status| status == Status::OK)
                );

                let list = async |index, start, end, end_inclusive| {
                    let request = list_request(index, start, end, end_inclusive);
                    match index {
                        Some(_) => list_index(&db, &request).await,
                        None => self::list(&db, &request).await,
                    }
                };
                let scan = async |index, start, end, end_inclusive| {
                    let request = scan_request(index, start, end, end_inclusive);
                    match index {
                        Some(_) => scanned(&scan_index(&db, &request).await),
                        None => scanned(&range_scan(&db, &request).await),
                    }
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
                        let context = format!("{encoder:?} [{start:?}, {end:?}]");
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
                        let context = format!("{encoder:?} [{start:?}, {end:?}]");
                        let mut expected = list(None, start, end, false).await;
                        let mut expected_scan = scan(None, start, end, false).await;
                        if compare_keys(start, end).is_le() && stored(end) {
                            expected.push(text(end.as_bytes()));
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
                db.close().await.unwrap();
            }
        }
    })
    .expect("compio starts");
}

/// With the hierarchical sorting, the entries of a key ending in "//" are one
/// level after the end bound of the key. A range with an inclusive end seeks
/// to them, rather than step through the rest of the level and the start of
/// the next one, and stops after them, before the entries of the keys that
/// extend the end key with the byte after the separator. Go counts the steps
/// of the iterator with a hook on the database: the test counts its reads of
/// the disk, which are those of a seek to the entries of the end key and a
/// step past them. The other secondary keys are long, so that a step through
/// their entries would read more.
#[test]
fn test_secondary_index_list_end_inclusive_seeks_to_end_key() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let long = "x".repeat(10_000);
        let mut records = vec![("p-a".to_string(), "a//".to_string())];
        for i in 0..100 {
            // After the end bound of "a//", in its level
            records.push((format!("p-b{i:03}"), format!("b/{i:03}{long}")));
            // In the next level, before the entries of "a//"
            records.push((format!("p-c{i:03}"), format!("0/0/{i:03}{long}")));
            // After the entries of "a//"
            records.push((format!("p-d{i:03}"), format!("a//\x02{i:03}{long}")));
        }
        let write = records.iter().map(|(key, secondary_key)| PutRequest {
            secondary_indexes: vec![index("idx", secondary_key)],
            ..put(key, key)
        });
        let mut callback = WrapperUpdateCallback::default();
        write_with(&db, &puts(write.collect()), 0, 0, &mut callback)
            .await
            .unwrap();
        // The entries go to the disk
        db.close().await.unwrap();

        let db = open_cold(&stores).await;
        let ops = stores.fs.ops();
        let list = list_request(Some("idx"), "a//", "a//", true);
        assert_eq!(list_index(&db, &list).await, ["p-a"]);
        let list_ops = stores.fs.ops() - ops;
        db.close().await.unwrap();

        let db = open_cold(&stores).await;
        let ops = stores.fs.ops();
        let mut it = db
            .key_prefix_iterator(b"__oxia/idx/idx/", b"__oxia/idx/idx/a//\x02")
            .unwrap();
        it.seek_ge(b"__oxia/idx/idx/a//").await.unwrap();
        assert!(it.seek_ge(b"__oxia/idx/idx/a//\x01").await.unwrap());
        assert!(!it.next().await.unwrap());
        assert_eq!(list_ops, stores.fs.ops() - ops);
        drop(it);
        db.close().await.unwrap();
    });
}

/// A list through an index fails on an entry whose key doesn't hold a
/// secondary key and the escaped key of a record, as it moves onto it, and is
/// then on no entry. Go's iterator panics as it reads the keys of such an
/// entry. Not in the Go tests otherwise.
#[test]
fn test_secondary_index_list_fails_on_malformed_entry() {
    simulate(async move |stores| {
        let kv = new_kv(&stores, 1, Encoder::Natural).await;
        let entries: [&[u8]; 3] = [
            b"__oxia/idx/idx/r\x01%2Fr",
            // No separator after the secondary key
            b"__oxia/idx/idx/s",
            // The key of the record doesn't unescape
            b"__oxia/idx/idx/t\x01%zz",
        ];
        put_records(&kv, &entries.map(|entry| (entry, &b""[..]))).await;
        kv.close().await.unwrap();
        let db = stores.open(Encoder::Natural).await;
        let list = |start, end| list_request(Some("idx"), start, end, false);

        assert_eq!(list_index(&db, &list("r", "s")).await, ["/r"]);
        for (start, end, failed_at, entry) in [
            ("s", "t", FailedAt::Start, entries[1]),
            ("r", "t", FailedAt::Move, entries[1]),
            ("t", "u", FailedAt::Start, entries[2]),
        ] {
            let context = format!("[{start}, {end})");
            let (at, err) = try_list_index(&db, &list(start, end)).await.unwrap_err();
            assert_eq!(at, failed_at, "{context}");
            let invalid = matches!(&err, DbError::InvalidIndexEntryKey { key } if key == entry);
            assert!(invalid, "{context}: {err}");
        }
        // A range scan reads the entries as a list does
        let scan = scan_request(Some("idx"), "s", "t", false);
        let (at, err) = try_scan_index(&db, &scan).await.unwrap_err();
        assert_eq!(at, FailedAt::Start);
        assert!(matches!(err, DbError::InvalidIndexEntryKey { .. }), "{err}");
        db.close().await.unwrap();
    });
}
