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

use crate::db::DbError;
use oxia_proto::io::oxia::proto::v1::GetRequestView;
use oxia_proto::io::oxia::proto::v1::GetResponse;
use oxia_proto::io::oxia::proto::v1::KeyComparisonType;
use oxia_proto::io::oxia::proto::v1::Status;

use std::task::Poll;

use buffa::{EnumValue, Message, MessageView};
use oxia_common::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{GetRequest, PutRequest, WriteRequest};
#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;

use super::*;
use crate::controller::lead::secondary_indexes::tests::*;
use crate::controller::lead::secondary_indexes::write::*;
use crate::controller::lead::tests::{new_kv, put_records};
use crate::db::tests::session_of;
use crate::db::tests::{get, index, poll_now, put, put_statuses, puts, simulate, write_with};

#[test]
fn test_secondary_index_get_checks_the_keys_that_the_requested_key_extends_on_split_child() {
    use crate::controller::lead::leader_controller::split_deferred_filter::tests::{
        index, index_get, new_split_child_db, split_keys_with,
    };
    crate::controller::lead::leader_controller::tests::simulate(async move |env| {
        let (left, right) = split_keys_with("key-{}", 1);
        let write = WriteRequest {
            puts: [(&left[0], "a"), (&right[0], "b")]
                .into_iter()
                .map(|(key, secondary_key)| PutRequest {
                    key: key.as_bytes().to_vec(),
                    value: key.as_bytes().to_vec(),
                    secondary_indexes: vec![index(secondary_key)],
                    ..PutRequest::default()
                })
                .collect(),
            ..WriteRequest::default()
        };
        let child = new_split_child_db(&env, &write).await;
        let cases = [
            (KeyComparisonType::FLOOR, "b\x01", Some(&left[0])),
            (KeyComparisonType::LOWER, "b\x01", Some(&left[0])),
            (KeyComparisonType::FLOOR, "b\x00", Some(&left[0])),
            (KeyComparisonType::LOWER, "b\x00", Some(&left[0])),
            (KeyComparisonType::CEILING, "a\x01", None),
        ];
        for (comparison, key, expected) in cases {
            let response = index_get(&child, key, comparison).await;
            match expected {
                Some(expected) => {
                    assert_eq!(
                        response.status.as_known(),
                        Some(Status::OK),
                        "{comparison:?}"
                    );
                    assert_eq!(
                        response.key.as_deref(),
                        Some(expected.as_bytes()),
                        "{comparison:?}"
                    );
                }
                None => {
                    assert_eq!(
                        response.status.as_known(),
                        Some(Status::KEY_NOT_FOUND),
                        "{comparison:?}"
                    );
                }
            }
        }
        child.close().await.unwrap();
    });
}

/// A get through an index finds the entries of that index only, around the
/// edges of its entries, next to which the entries of the other indexes sort.
/// The gets reuse a working space and a response, which a get that finds no
/// entry leaves without the keys of a record.
#[test]
fn test_secondary_indices_get_bounded_to_requested_index() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        // Three indexes whose entries are next to each other among the keys:
        // "id" < "md5" < "schemaId". The "md5" index only has "m"
        let records = [
            ("/id-aa", "id", "aa"),
            ("/md5-m", "md5", "m"),
            ("/schema-zz", "schemaId", "zz"),
        ];
        let write = records.map(|(key, name, secondary_key)| PutRequest {
            secondary_indexes: vec![index(name, secondary_key)],
            ..put(key, "v")
        });
        let mut callback = WrapperUpdateCallback::default();
        write_with(&db, &puts(write.into()), 0, 0, &mut callback)
            .await
            .unwrap();

        let md5 = || found("/md5-m", "m");
        let cases = [
            // The entry of "md5", from around it
            ("md5", KeyComparisonType::EQUAL, "m", md5()),
            ("md5", KeyComparisonType::CEILING, "b", md5()),
            ("md5", KeyComparisonType::HIGHER, "b", md5()),
            ("md5", KeyComparisonType::FLOOR, "x", md5()),
            ("md5", KeyComparisonType::LOWER, "x", md5()),
            // Below it, not the entries of "id"
            ("md5", KeyComparisonType::FLOOR, "b", None),
            ("md5", KeyComparisonType::LOWER, "b", None),
            ("md5", KeyComparisonType::EQUAL, "aa", None),
            // Nor for the shorter key "b", which "b\x01" extends
            ("md5", KeyComparisonType::LOWER, "b\x01", None),
            // Above it, not the entries of "schemaId"
            ("md5", KeyComparisonType::CEILING, "x", None),
            ("md5", KeyComparisonType::HIGHER, "x", None),
            ("md5", KeyComparisonType::HIGHER, "m", None),
            ("md5", KeyComparisonType::EQUAL, "zz", None),
            // Nor past the entry of "m", which "m\x01" extends
            ("md5", KeyComparisonType::CEILING, "m\x01", None),
            // An index without entries
            ("missing", KeyComparisonType::FLOOR, "x", None),
            ("missing", KeyComparisonType::CEILING, "b", None),
            ("missing", KeyComparisonType::LOWER, "x", None),
            ("missing", KeyComparisonType::HIGHER, "b", None),
        ];
        let mut buf = IndexGetBuf::default();
        let mut response = GetResponse::default();
        for (name, comparison, key, expected) in cases {
            let request = get_request(name, key, comparison);
            get_into(&db, &request, &mut buf, &mut response)
                .await
                .unwrap();
            assert_eq!(got(&response), expected, "{name} {comparison:?} {key}");
        }
        db.close().await.unwrap();
    });
}

/// Every record is indexed by its own key, so a get through the index finds
/// the same record as the same get of the keys, in either key sorting. The
/// keys mix '/' with the bytes right below and above it, and "/" right after
/// the '/' that ends the prefix of the index makes a "//". The hierarchical
/// sorting groups the entries of an index by level, and other internal keys
/// sort between the groups: here, the entries of a second index, and the
/// shadow key of the ephemeral record. The session is the key of the session
/// that the session manager writes, without the manager.
#[test]
fn test_secondary_indices_get_follows_key_sorting() {
    let keys = ["a.c", "a0", "b/x", "a/y/z", "/"];
    let ephemeral = "a0";
    let queries = [
        "/", "a", "a.c", "a/", "a/y/y", "a/y/z", "a/z", "a0", "b", "b/x", "b/y", "c/d/e/f",
    ];
    let comparisons = [
        KeyComparisonType::FLOOR,
        KeyComparisonType::LOWER,
        KeyComparisonType::CEILING,
        KeyComparisonType::HIGHER,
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
            assert_eq!(put_statuses(&response), [Status::OK; 5]);

            for key in keys {
                let request = get_request("idx", key, KeyComparisonType::EQUAL);
                let response = get_index(&db, &request).await.unwrap();
                assert_eq!(got(&response), found(key, key), "{encoder:?} {key:?}");
            }
            for comparison in comparisons {
                for query in queries {
                    let context = format!("{encoder:?} {comparison:?} {query:?}");
                    let request = GetRequest {
                        secondary_index_name: None,
                        ..get_request("", query, comparison)
                    };
                    let primary = get(&db, &request).await.unwrap();
                    let request = get_request("idx", query, comparison);
                    let through_index = get_index(&db, &request).await.unwrap();
                    assert_eq!(primary.status, through_index.status, "{context}");
                    assert_eq!(primary.key, through_index.key, "{context}");
                    let secondary_key = &through_index.secondary_index_key;
                    assert_eq!(&primary.key, secondary_key, "{context}");
                }
            }
            db.close().await.unwrap();
        });
    }
}

/// A get through an index reads the record of the entry it finds as it was
/// when it found the entry: a record moved to another secondary key since
/// comes as it was. Go writes after the get makes its iterator, with a hook on
/// the database: the test makes the iterator of the get itself.
#[test]
fn test_secondary_index_get_returns_record_as_of_entry() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let mut callback = WrapperUpdateCallback::default();
        let put_at = |secondary_key: &str| {
            puts(vec![PutRequest {
                secondary_indexes: vec![index("my-idx", secondary_key)],
                ..put("/a", secondary_key)
            }])
        };
        write_with(&db, &put_at("0"), 0, 0, &mut callback)
            .await
            .unwrap();

        let request = GetRequest {
            include_value: true,
            ..get_request("my-idx", "0", KeyComparisonType::EQUAL)
        };
        let bytes = request.encode_to_vec();
        let view = GetRequestView::decode_view(&bytes).unwrap();
        let mut buf = IndexGetBuf::default();
        buf.set_index(b"my-idx");
        let mut it = db.key_prefix_iterator(&buf.prefix, b"").unwrap();
        write_with(&db, &put_at("1"), 1, 0, &mut callback)
            .await
            .unwrap();
        let mut response = GetResponse::default();
        get_from(&mut it, db.encoder(), &view, &mut buf, &mut response)
            .await
            .unwrap();
        assert_eq!(got(&response), found("/a", "0"));
        assert_eq!(response.value.as_deref(), Some(&b"0"[..]));
        drop(it);

        // The record has moved since
        assert_eq!(got(&get_index(&db, &request).await.unwrap()), None);
        db.close().await.unwrap();
    });
}

/// A get through an index skips the entries of the secondary keys that extend
/// the requested one with the separator, which sort among the entries of the
/// key, in either key sorting: the entries of "a\x01" sort before the one of
/// "a", and the ones of "a\x01x" after it. Not in the Go test: the record of
/// "c", where the skip of the entries of "b\x01" lands, and the get of HIGHER.
#[test]
fn test_secondary_index_get_skips_entries_of_longer_secondary_keys() {
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async move |stores| {
            let db = stores.open(encoder).await;
            let records = [
                ("/a", "a"),
                ("/b", "a\x01"),
                ("/c", "a\x01x"),
                ("/d", "b\x01"),
                ("/e", "c"),
            ];
            let write = records.map(|(key, secondary_key)| PutRequest {
                secondary_indexes: vec![index("my-idx", secondary_key)],
                ..put(key, key)
            });
            let mut callback = WrapperUpdateCallback::default();
            write_with(&db, &puts(write.into()), 0, 0, &mut callback)
                .await
                .unwrap();

            for (comparison, key, expected) in [
                (KeyComparisonType::EQUAL, "a", found("/a", "a")),
                (KeyComparisonType::FLOOR, "a", found("/a", "a")),
                (KeyComparisonType::CEILING, "a", found("/a", "a")),
                (KeyComparisonType::EQUAL, "a\x01", found("/b", "a\x01")),
                (KeyComparisonType::EQUAL, "a\x01x", found("/c", "a\x01x")),
                // Without entries of the key, the get goes on from the search
                // key
                (KeyComparisonType::CEILING, "b", found("/d", "b\x01")),
                (KeyComparisonType::EQUAL, "b", None),
                (KeyComparisonType::EQUAL, "0", None),
                // HIGHER finds the longer keys, which come after the key
                (KeyComparisonType::HIGHER, "a", found("/b", "a\x01")),
            ] {
                let response = get_index(&db, &get_request("my-idx", key, comparison))
                    .await
                    .unwrap();
                let context = format!("{encoder:?} {comparison:?} {key:?}");
                assert_eq!(got(&response), expected, "{context}");
            }
            db.close().await.unwrap();
        });
    }
}

/// A get through an index seeks past the entries of each secondary key that
/// extends the requested one with the separator, rather than step through
/// them. Go counts the steps of the iterator with a hook on the database: the
/// test counts the reads of the disk, which are those of the seeks of the get
/// and of the read of its record. The keys of the records are long, so that a
/// step through their entries would read more.
#[test]
fn test_secondary_index_get_seeks_past_the_entries_of_longer_secondary_keys() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let long = "x".repeat(10_000);
        let mut records = vec![("/a".to_string(), "a")];
        for i in 0..100 {
            // Two runs of entries before the one of "a", of the keys that
            // extend it with the separator, and with two of them
            records.push((format!("/b{i:03}{long}"), "a\x01"));
            records.push((format!("/c{i:03}{long}"), "a\x01\x01"));
        }
        let write = records.iter().map(|(key, secondary_key)| PutRequest {
            secondary_indexes: vec![index("idx", secondary_key)],
            ..put(key, "v")
        });
        let mut callback = WrapperUpdateCallback::default();
        write_with(&db, &puts(write.collect()), 0, 0, &mut callback)
            .await
            .unwrap();
        // The entries go to the disk
        db.close().await.unwrap();

        for comparison in [
            KeyComparisonType::EQUAL,
            KeyComparisonType::FLOOR,
            KeyComparisonType::CEILING,
        ] {
            let db = open_cold(&stores).await;
            let ops = stores.fs.ops();
            let request = get_request("idx", "a", comparison);
            let response = get_index(&db, &request).await.unwrap();
            assert_eq!(got(&response), found("/a", "a"), "{comparison:?}");
            let get_ops = stores.fs.ops() - ops;
            db.close().await.unwrap();

            // To the search key, past the entries of "a\x01\x01", then past
            // the ones of "a\x01", to the entry of "a"
            let db = open_cold(&stores).await;
            let ops = stores.fs.ops();
            let mut it = db.key_prefix_iterator(b"__oxia/idx/idx/", b"").unwrap();
            it.seek_ge(b"__oxia/idx/idx/a\x01").await.unwrap();
            it.seek_ge(b"__oxia/idx/idx/a\x01\x01\x02").await.unwrap();
            it.seek_ge(b"__oxia/idx/idx/a\x01\x02").await.unwrap();
            assert_eq!(it.key(), b"__oxia/idx/idx/a\x01%2Fa");
            let mut record = GetResponse::default();
            it.record(b"/a", b"a", false, &mut record).await.unwrap();
            assert_eq!(get_ops, stores.fs.ops() - ops, "{comparison:?}");
            drop(it);
            db.close().await.unwrap();
        }
    });
}

/// A get through an index with an unknown comparison fails once it is on an
/// entry, as Go's does, and finds no record on an index without entries,
/// which the Go test doesn't check.
#[test]
fn test_secondary_index_get_unsupported_comparison_type() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let write = puts(vec![PutRequest {
            secondary_indexes: vec![index("my-idx", "0")],
            ..put("/a", "0")
        }]);
        write_with(&db, &write, 0, 0, &mut WrapperUpdateCallback::default())
            .await
            .unwrap();

        let unknown = |name| GetRequest {
            comparison_type: EnumValue::from(999),
            ..get_request(name, "0", KeyComparisonType::EQUAL)
        };
        let err = get_index(&db, &unknown("my-idx")).await.unwrap_err();
        assert!(matches!(err, DbError::UnsupportedComparison(999)), "{err}");
        let response = get_index(&db, &unknown("missing")).await.unwrap();
        assert_eq!(got(&response), None);
        db.close().await.unwrap();
    });
}

/// A get through an index fails on an entry whose key of a record doesn't
/// unescape, as it finds it: LOWER too, as the last entry of a shorter key
/// that the requested key extends with the separator, which the Go test
/// doesn't check.
#[test]
fn test_secondary_index_get_fails_on_malformed_primary_key() {
    simulate(async move |stores| {
        let kv = new_kv(&stores, 1, Encoder::Natural).await;
        let entry: &[u8] = b"__oxia/idx/idx/s\x01%zz";
        put_records(&kv, &[(entry, b"")]).await;
        kv.close().await.unwrap();
        let db = stores.open(Encoder::Natural).await;

        for (comparison, requested) in [
            (KeyComparisonType::EQUAL, "s"),
            (KeyComparisonType::LOWER, "s\x01"),
        ] {
            let request = get_request("idx", requested, comparison);
            let err = get_index(&db, &request).await.unwrap_err();
            let invalid = matches!(&err, DbError::InvalidIndexEntryKey { key } if key == entry);
            assert!(invalid, "{comparison:?}: {err}");
        }
        db.close().await.unwrap();
    });
}

/// A get through an index that finds an entry whose record is gone finds no
/// record, with the keys of the entry, as Go's does: the ends of the sessions
/// leave such entries without FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP. Not
/// in the Go tests.
#[test]
fn test_secondary_index_get_returns_keys_of_entry_without_record() {
    simulate(async move |stores| {
        let kv = new_kv(&stores, 1, Encoder::Natural).await;
        put_records(&kv, &[(b"__oxia/idx/idx/s\x01%2Fgone", b"")]).await;
        kv.close().await.unwrap();
        let db = stores.open(Encoder::Natural).await;

        let request = get_request("idx", "s", KeyComparisonType::EQUAL);
        let response = get_index(&db, &request).await.unwrap();
        let expected = GetResponse {
            status: Status::KEY_NOT_FOUND.into(),
            key: Some(b"/gone".to_vec()),
            secondary_index_key: Some(b"s".to_vec()),
            ..Default::default()
        };
        assert_eq!(response, expected);
        db.close().await.unwrap();
    });
}

/// Once its working space and its response have grown, a get through an index
/// allocates nothing of its own (D39): as many bytes as the same moves of its
/// prefix iterator and the read of the record, over a seek past the entry of
/// a longer secondary key, a step forward, a step back, the seeks of LOWER
/// to the last entry of a shorter key that the requested key extends, back
/// over the entry of a longer one, and the seek of CEILING back to the
/// entries of the keys that extend the requested one with NUL, and its step
/// over the entry of a shorter key. Not in the Go tests.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_secondary_index_get_allocations() {
    /// A move of a prefix iterator.
    enum Move {
        SeekGe(&'static [u8]),
        SeekLt(&'static [u8]),
        Next,
        Prev,
    }

    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        // In the order of their entries: the one of "b\x01#", which extends
        // "b" with the separator, sorts before the one of "b", and the one of
        // "c\x01x", which extends "c", after the one of "c"
        let records = [
            ("/aaaaaaaa", "aaaaaaaa"),
            ("/c", "b\x01#"),
            ("/b", "b"),
            ("/d", "c"),
            ("/e", "c\x01x"),
        ];
        let write = records.map(|(key, secondary_key)| PutRequest {
            secondary_indexes: vec![index("idx", secondary_key)],
            ..put(key, "v")
        });
        let mut callback = WrapperUpdateCallback::default();
        write_with(&db, &puts(write.into()), 0, 0, &mut callback)
            .await
            .unwrap();
        // The longest record grows the response of the moves
        let mut raw_response = GetResponse::default();
        let mut it = db.key_prefix_iterator(b"", b"").unwrap();
        let read = it.record(b"/aaaaaaaa", b"aaaaaaaa", false, &mut raw_response);
        read.await.unwrap();
        drop(it);

        let cases: [(_, _, _, &[Move]); 5] = [
            (
                KeyComparisonType::EQUAL,
                "b",
                ("/b", "b"),
                &[
                    Move::SeekGe(b"__oxia/idx/idx/b\x01"),
                    Move::SeekGe(b"__oxia/idx/idx/b\x01#\x02"),
                ],
            ),
            (
                KeyComparisonType::HIGHER,
                "aaaaaaaa",
                ("/c", "b\x01#"),
                &[Move::SeekGe(b"__oxia/idx/idx/aaaaaaaa\x00"), Move::Next],
            ),
            (
                KeyComparisonType::FLOOR,
                "bb",
                ("/b", "b"),
                &[Move::SeekGe(b"__oxia/idx/idx/bb\x01"), Move::Prev],
            ),
            (
                KeyComparisonType::LOWER,
                "c\x01",
                ("/d", "c"),
                &[
                    Move::SeekLt(b"__oxia/idx/idx/c\x01\x01"),
                    Move::SeekLt(b"__oxia/idx/idx/c\x02"),
                    Move::SeekLt(b"__oxia/idx/idx/c\x01x\x01"),
                ],
            ),
            (
                KeyComparisonType::CEILING,
                "c\x01",
                ("/e", "c\x01x"),
                &[
                    Move::SeekGe(b"__oxia/idx/idx/c\x01\x01"),
                    Move::SeekGe(b"__oxia/idx/idx/c\x01\x00"),
                    Move::Next,
                ],
            ),
        ];
        let mut buf = IndexGetBuf::default();
        for (comparison, key, (primary_key, secondary_key), moves) in cases {
            let context = format!("{comparison:?} {key:?}");
            let bytes = get_request("idx", key, comparison).encode_to_vec();
            let view = GetRequestView::decode_view(&bytes).unwrap();
            let mut response = GetResponse::default();
            // The first get grows the working space and the response
            let first = poll_now(secondary_index_get(&db, &view, &mut buf, &mut response));
            assert!(matches!(first, Poll::Ready(Ok(()))), "{context}");
            let expected = found(primary_key, secondary_key);
            assert_eq!(got(&response), expected, "{context}");
            let (allocated, done) = allocated_bytes(|| {
                poll_now(secondary_index_get(&db, &view, &mut buf, &mut response))
            });
            assert!(matches!(done, Poll::Ready(Ok(()))), "{context}");
            let (moved, read) = allocated_bytes(|| {
                let mut it = db.key_prefix_iterator(b"__oxia/idx/idx/", b"").unwrap();
                for step in moves {
                    let _ = match step {
                        Move::SeekGe(key) => poll_now(it.seek_ge(key)),
                        Move::SeekLt(key) => poll_now(it.seek_lt(key)),
                        Move::Next => poll_now(it.next()),
                        Move::Prev => poll_now(it.prev()),
                    };
                }
                let (key, secondary_key) = (primary_key.as_bytes(), secondary_key.as_bytes());
                poll_now(it.record(key, secondary_key, false, &mut raw_response))
            });
            assert!(matches!(read, Poll::Ready(Ok(()))), "{context}");
            assert_eq!(allocated, moved, "{context}");
        }
        db.close().await.unwrap();
    });
}
