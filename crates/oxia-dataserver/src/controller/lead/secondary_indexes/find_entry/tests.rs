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

use oxia_proto::io::oxia::proto::v1::KeyComparisonType;

use oxia_common::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::PutRequest;

use crate::controller::lead::secondary_indexes::tests::*;
use crate::controller::lead::secondary_indexes::write::*;
use crate::controller::lead::tests::{new_kv, put_records};
use crate::db::tests::{index, put, puts, simulate, write_with};

/// A get through an index with HIGHER finds the key that extends the requested
/// one with the separator, whose entry sorts among the entries of the
/// requested key, in either key sorting: it can't seek past the end of those.
/// Go runs the get through the leader controller.
#[test]
fn test_secondary_index_get_higher_returns_longer_key_with_separator() {
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async move |stores| {
            let db = stores.open(encoder).await;
            let records = [("/a", "a"), ("/c", "a\x01x"), ("/d", "b")];
            let write = records.map(|(key, secondary_key)| PutRequest {
                secondary_indexes: vec![index("idx", secondary_key)],
                ..put(key, key)
            });
            let mut callback = WrapperUpdateCallback::default();
            write_with(&db, &puts(write.into()), 0, 0, &mut callback)
                .await
                .unwrap();

            let request = get_request("idx", "a", KeyComparisonType::HIGHER);
            let response = get_index(&db, &request).await.unwrap();
            assert_eq!(got(&response), found("/c", "a\x01x"), "{encoder:?}");
            db.close().await.unwrap();
        });
    }
}

/// A get through an index with HIGHER steps past the entries of the requested
/// key, which many records share, in either key sorting. Go runs the gets
/// through the leader controller.
#[test]
fn test_secondary_indices_get_higher_skips_shared_secondary_key() {
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async move |stores| {
            let db = stores.open(encoder).await;
            // Many records share the secondary key "m", with one record on each
            // side of it
            let mut records = vec![("l".to_string(), "l"), ("n".to_string(), "n")];
            records.extend((0..50).map(|i| (format!("m-{i:02}"), "m")));
            let write = records.iter().map(|(key, secondary_key)| PutRequest {
                secondary_indexes: vec![index("idx", secondary_key)],
                ..put(key, key)
            });
            let mut callback = WrapperUpdateCallback::default();
            write_with(&db, &puts(write.collect()), 0, 0, &mut callback)
                .await
                .unwrap();

            for (key, expected) in [
                ("l", found("m-00", "m")),
                ("m", found("n", "n")),
                ("n", None),
            ] {
                let request = get_request("idx", key, KeyComparisonType::HIGHER);
                let response = get_index(&db, &request).await.unwrap();
                assert_eq!(got(&response), expected, "{encoder:?} higher than {key:?}");
            }
            db.close().await.unwrap();
        });
    }
}

/// A get through an index finds the shorter keys that the requested key
/// extends with the separator, whose entries can sort after its search key, in
/// either key sorting: the ones of "b\x01" ("b\x01\x01%2Fd") after the search
/// key of "b\x01\x01" ("b\x01\x01\x01"), and the ones of "a" ("a\x01%2Fa")
/// after the one of "a\x01" ("a\x01\x01").
#[test]
fn test_secondary_index_get_finds_keys_that_the_requested_key_extends() {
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
                secondary_indexes: vec![index("idx", secondary_key)],
                ..put(key, key)
            });
            let mut callback = WrapperUpdateCallback::default();
            write_with(&db, &puts(write.into()), 0, 0, &mut callback)
                .await
                .unwrap();

            let c = || found("/c", "a\x01x");
            let d = || found("/d", "b\x01");
            let e = || found("/e", "c");
            for (comparison, key, expected) in [
                // "b\x01" is the greatest key before "b\x01\x01", and "c" the
                // least after
                (KeyComparisonType::FLOOR, "b\x01\x01", d()),
                (KeyComparisonType::LOWER, "b\x01\x01", d()),
                (KeyComparisonType::CEILING, "b\x01\x01", e()),
                (KeyComparisonType::HIGHER, "b\x01\x01", e()),
                // "b\x01\x01" has no entries: LOWER goes on with "b\x01"
                (KeyComparisonType::LOWER, "b\x01\x01\x01", d()),
                // No entry sorts before the search key of "a\x01": LOWER seeks
                // the last entry of "a", back over the ones of "a\x01x"
                (KeyComparisonType::LOWER, "a\x01", found("/a", "a")),
                // "a\x01x" sorts between "a" and "a\x01z"
                (KeyComparisonType::LOWER, "a\x01z", c()),
                // CEILING steps over the entries of "a\x01" and of "a"
                (KeyComparisonType::CEILING, "a\x01\x01", c()),
                // LOWER looks at the longest shorter key first: "a\x01", then
                // "a". Not in the Go test
                (KeyComparisonType::LOWER, "a\x01\x01", found("/b", "a\x01")),
            ] {
                let response = get_index(&db, &get_request("idx", key, comparison))
                    .await
                    .unwrap();
                let context = format!("{encoder:?} {comparison:?} {key:?}");
                assert_eq!(got(&response), expected, "{context}");
            }
            db.close().await.unwrap();
        });
    }
}

/// A get through an index answers in the order of the secondary keys where a
/// key extends another one with NUL, in either key sorting: "9" < "a" <
/// "a\x00" < "b". NUL sorts before the separator, so the entry of "a"
/// ("a\x01%2Fx") sorts after the search key of "a\x00" ("a\x00\x01"), and the
/// one of "c\x00d" ("c\x00d\x01%2Fw") before the search key of "c" ("c\x01").
#[test]
fn test_secondary_index_get_finds_keys_that_the_requested_key_extends_with_nul() {
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async move |stores| {
            let db = stores.open(encoder).await;
            let records = [("/y", "9"), ("/x", "a"), ("/z", "b"), ("/w", "c\x00d")];
            let write = records.map(|(key, secondary_key)| PutRequest {
                secondary_indexes: vec![index("idx", secondary_key)],
                ..put(key, key)
            });
            let mut callback = WrapperUpdateCallback::default();
            write_with(&db, &puts(write.into()), 0, 0, &mut callback)
                .await
                .unwrap();

            let x = || found("/x", "a");
            let z = || found("/z", "b");
            let w = || found("/w", "c\x00d");
            for (comparison, key, expected) in [
                // "a" is the greatest key at or before "a\x00", and "b" the
                // least after
                (KeyComparisonType::FLOOR, "a\x00", x()),
                (KeyComparisonType::CEILING, "a\x00", z()),
                (KeyComparisonType::LOWER, "a\x00", x()),
                (KeyComparisonType::HIGHER, "a\x00", z()),
                // The requested key can end with more NULs, or a key extend it
                // with one
                (KeyComparisonType::LOWER, "b\x00\x00", z()),
                (KeyComparisonType::FLOOR, "c\x00d\x00", w()),
                (KeyComparisonType::CEILING, "c", w()),
                (KeyComparisonType::HIGHER, "c", w()),
                (KeyComparisonType::FLOOR, "c", z()),
                (KeyComparisonType::LOWER, "c", z()),
            ] {
                let response = get_index(&db, &get_request("idx", key, comparison))
                    .await
                    .unwrap();
                let context = format!("{encoder:?} {comparison:?} {key:?}");
                assert_eq!(got(&response), expected, "{context}");
            }
            db.close().await.unwrap();
        });
    }
}

/// A get through an index with CEILING finds the entry of the requested key
/// rather than the one of a key that extends it with NUL, which sorts before
/// it among the entries, in either key sorting; and HIGHER finds that one.
#[test]
fn test_secondary_index_ceiling_prefers_the_exact_key_over_its_nul_extension() {
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async move |stores| {
            let db = stores.open(encoder).await;
            let records = [("/x", "a"), ("/y", "a\x00b")];
            let write = records.map(|(key, secondary_key)| PutRequest {
                secondary_indexes: vec![index("idx", secondary_key)],
                ..put(key, key)
            });
            let mut callback = WrapperUpdateCallback::default();
            write_with(&db, &puts(write.into()), 0, 0, &mut callback)
                .await
                .unwrap();

            let x = || found("/x", "a");
            let y = || found("/y", "a\x00b");
            for (comparison, key, expected) in [
                (KeyComparisonType::CEILING, "a", x()),
                (KeyComparisonType::HIGHER, "a", y()),
                (KeyComparisonType::FLOOR, "a\x00b", y()),
                (KeyComparisonType::LOWER, "a\x00b", x()),
            ] {
                let response = get_index(&db, &get_request("idx", key, comparison))
                    .await
                    .unwrap();
                let context = format!("{encoder:?} {comparison:?} {key:?}");
                assert_eq!(got(&response), expected, "{context}");
            }
            db.close().await.unwrap();
        });
    }
}

/// A get through an index with CEILING from a key without entries finds the
/// key that extends it with NUL before the one that extends it with the
/// separator, as Go's does, in either key sorting: the seek past the entries
/// of the longer keys lands on the one of "c\x01x", and the get goes back to
/// the one of "c\x00d", which sorts before the search key of "c". Not in the
/// Go tests.
#[test]
fn test_secondary_index_ceiling_finds_nul_extension_before_separator_extension() {
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async move |stores| {
            let db = stores.open(encoder).await;
            let records = [("/w", "c\x00d"), ("/v", "c\x01x")];
            let write = records.map(|(key, secondary_key)| PutRequest {
                secondary_indexes: vec![index("idx", secondary_key)],
                ..put(key, key)
            });
            let mut callback = WrapperUpdateCallback::default();
            write_with(&db, &puts(write.into()), 0, 0, &mut callback)
                .await
                .unwrap();

            for comparison in [KeyComparisonType::CEILING, KeyComparisonType::HIGHER] {
                let response = get_index(&db, &get_request("idx", "c", comparison))
                    .await
                    .unwrap();
                let context = format!("{encoder:?} {comparison:?}");
                assert_eq!(got(&response), found("/w", "c\x00d"), "{context}");
            }
            db.close().await.unwrap();
        });
    }
}

/// A get through an index with LOWER whose walk back from the search key goes
/// past every entry still finds the entry of a shorter key that the requested
/// key extends with NUL, as Go's does, in either key sorting: the walk from
/// the search key of "a\x00b" passes the entry of "a\x00b\x00", which is the
/// only one before it and sorts after "a\x00b", and the get finds the one of
/// "a", after the search key. Not in the Go tests.
#[test]
fn test_secondary_index_lower_finds_shorter_key_past_every_entry() {
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async move |stores| {
            let db = stores.open(encoder).await;
            let records = [("/x", "a"), ("/z", "a\x00b\x00")];
            let write = records.map(|(key, secondary_key)| PutRequest {
                secondary_indexes: vec![index("idx", secondary_key)],
                ..put(key, key)
            });
            let mut callback = WrapperUpdateCallback::default();
            write_with(&db, &puts(write.into()), 0, 0, &mut callback)
                .await
                .unwrap();

            let request = get_request("idx", "a\x00b", KeyComparisonType::LOWER);
            let response = get_index(&db, &request).await.unwrap();
            assert_eq!(got(&response), found("/x", "a"), "{encoder:?}");
            db.close().await.unwrap();
        });
    }
}

/// A get through an index with LOWER finds the entry of a shorter key that the
/// requested key extends with the separator as Go's does, in either key
/// sorting: the entry that its walk back from the search key finds, if it is
/// one of the key, which is the last one before the search key rather than the
/// last one of the key; or else the last entry of the key, which can sort
/// right before the search key of a longer key. The entries of "a" are
/// "a\x010" and "a\x01x", around the search key of "a\x015", "a\x015\x01",
/// and the one of "x" sorts right before the search key of "a\x01x". Not in
/// the Go tests.
#[test]
fn test_secondary_index_get_lower_finds_entry_of_shorter_key() {
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async move |stores| {
            let db = stores.open(encoder).await;
            let records = [("0", "a"), ("x", "a"), ("/c", "a\x01x")];
            let write = records.map(|(key, secondary_key)| PutRequest {
                secondary_indexes: vec![index("idx", secondary_key)],
                ..put(key, key)
            });
            let mut callback = WrapperUpdateCallback::default();
            write_with(&db, &puts(write.into()), 0, 0, &mut callback)
                .await
                .unwrap();

            for (key, expected) in [("a\x015", found("0", "a")), ("a\x01", found("x", "a"))] {
                let request = get_request("idx", key, KeyComparisonType::LOWER);
                let response = get_index(&db, &request).await.unwrap();
                assert_eq!(got(&response), expected, "{encoder:?} {key:?}");
            }
            db.close().await.unwrap();
        });
    }
}

/// A get through an index with LOWER answers with the entry that its walk
/// back from the search key finds when the last entry of the shorter key that
/// the requested key extends has no key of a record, as Go's does. With the
/// hierarchical sorting, the search key of "a\x01\x01/" sorts one level after
/// the entries of "a" and of "a\x01": the walk finds the entry of "a", and the
/// shorter key "a\x01" has only an entry without a key of a record. Not in the
/// Go tests.
#[test]
fn test_secondary_index_get_lower_ignores_shorter_key_entry_without_primary_key() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let write = puts(vec![PutRequest {
            secondary_indexes: vec![index("idx", "a")],
            ..put("/c", "0")
        }]);
        write_with(&db, &write, 0, 0, &mut WrapperUpdateCallback::default())
            .await
            .unwrap();
        db.close().await.unwrap();
        let kv = new_kv(&stores, 1, Encoder::Hierarchical).await;
        put_records(&kv, &[(b"__oxia/idx/idx/a\x01\x01", b"")]).await;
        kv.close().await.unwrap();
        let db = stores.open(Encoder::Hierarchical).await;

        let request = get_request("idx", "a\x01\x01/", KeyComparisonType::LOWER);
        let response = get_index(&db, &request).await.unwrap();
        assert_eq!(got(&response), found("/c", "a"));
        db.close().await.unwrap();
    });
}

/// A get through an index that finds an entry without the key of a record
/// finds no record, rather than fail: keys that are not ones of entries, which
/// Go reads as entries without keys, and, not in the Go tests, an entry with
/// an empty key of a record, which each comparison finds.
#[test]
fn test_secondary_index_get_skips_entries_without_primary_key() {
    let empty_key = &b"__oxia/idx/idx/s\x01"[..];
    for (comparison, key, entry) in [
        (KeyComparisonType::LOWER, "", &b"__oxia/idx/idx/"[..]),
        (KeyComparisonType::CEILING, "a", &b"__oxia/idx/idx/b"[..]),
        (KeyComparisonType::HIGHER, "", &b"__oxia/idx/idx/a"[..]),
        (KeyComparisonType::EQUAL, "s", empty_key),
        (KeyComparisonType::CEILING, "s", empty_key),
        (KeyComparisonType::LOWER, "t", empty_key),
        (KeyComparisonType::HIGHER, "r", empty_key),
    ] {
        simulate(async move |stores| {
            let kv = new_kv(&stores, 1, Encoder::Natural).await;
            put_records(&kv, &[(entry, b"")]).await;
            kv.close().await.unwrap();
            let db = stores.open(Encoder::Natural).await;

            let response = get_index(&db, &get_request("idx", key, comparison))
                .await
                .unwrap();
            assert_eq!(got(&response), None, "{comparison:?} {key:?}");
            db.close().await.unwrap();
        });
    }
}

/// A get through an index with FLOOR steps past an entry without the key of a
/// record, to the entry before it, without the keys of the entry it stepped
/// back from. Not in the Go tests.
#[test]
fn test_secondary_index_get_floor_steps_past_entries_without_primary_key() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let write = puts(
            ["a", "c"]
                .map(|key| PutRequest {
                    secondary_indexes: vec![index("idx", key)],
                    ..put(format!("/{key}"), "0")
                })
                .into(),
        );
        write_with(&db, &write, 0, 0, &mut WrapperUpdateCallback::default())
            .await
            .unwrap();
        db.close().await.unwrap();
        // Not the key of an entry, between the ones of "a" and "c"
        let kv = new_kv(&stores, 1, Encoder::Natural).await;
        put_records(&kv, &[(b"__oxia/idx/idx/b", b"")]).await;
        kv.close().await.unwrap();
        let db = stores.open(Encoder::Natural).await;

        let request = get_request("idx", "b", KeyComparisonType::FLOOR);
        let response = get_index(&db, &request).await.unwrap();
        assert_eq!(got(&response), found("/a", "a"));
        db.close().await.unwrap();
    });
}
