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

//! The tests of the gets through the secondary indexes.

use oxia_proto::io::oxia::proto::v1::{GetRequest, GetResponse, KeyComparisonType, PutRequest};

use crate::Shard;
use crate::state::leader::session::tests::create_session;
use oxia_db::tests::sec_indexes::{found, get_request, got};
use oxia_db::tests::{index, put, puts};

use super::fixtures::simulate;
use super::requests::{indexed_puts, read_all, read_one};
use oxia_key::compare::Encoder;

#[compio::test]
async fn test_secondary_indices_get() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.write_and_wait(indexed_puts()).await.unwrap();
        let get = GetRequest {
            key: b"2".to_vec(),
            include_value: true,
            secondary_index_name: Some(b"my-idx".to_vec()),
            ..GetRequest::default()
        };
        let results = read_all(&lc, vec![get]).await.unwrap();
        assert_eq!(results[0].key.as_deref(), Some(&b"/c"[..]));
        assert_eq!(results[0].value.as_deref(), Some(&b"2"[..]));
        lc.close().await.unwrap();
    })
    .await;
}

/// A get through an index finds the entries of that index only, around the
/// edges of its entries, next to which the entries of the other indexes sort.
#[compio::test]
async fn test_secondary_indices_get_bounded_to_requested_index() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        // Three indexes whose entries are next to each other among the keys:
        // "id" < "md5" < "schemaId". The "md5" index only has "m"
        let records = [
            ("/id-aa", "0", "id", "aa"),
            ("/md5-m", "1", "md5", "m"),
            ("/schema-zz", "2", "schemaId", "zz"),
        ];
        let write = records.map(|(key, value, name, secondary_key)| PutRequest {
            secondary_indexes: vec![index(name, secondary_key)],
            ..put(key, value)
        });
        lc.write_and_wait(puts(write.into())).await.unwrap();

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
            // Above it, not the entries of "schemaId"
            ("md5", KeyComparisonType::CEILING, "x", None),
            ("md5", KeyComparisonType::HIGHER, "x", None),
            ("md5", KeyComparisonType::HIGHER, "m", None),
            ("md5", KeyComparisonType::EQUAL, "zz", None),
            // An index without entries
            ("missing", KeyComparisonType::FLOOR, "x", None),
            ("missing", KeyComparisonType::CEILING, "b", None),
            ("missing", KeyComparisonType::LOWER, "x", None),
            ("missing", KeyComparisonType::HIGHER, "b", None),
        ];
        for (name, comparison, key, expected) in cases {
            let response = read_one(&lc, get_request(name, key, comparison)).await;
            assert_eq!(got(&response), expected, "{name} {comparison:?} {key}");
        }
        lc.close().await.unwrap();
    })
    .await;
}

/// Every record is indexed by its own key, so a get through the index finds
/// the same record as the same get of the keys, in either key sorting. The
/// keys mix '/' with the bytes right below and above it, and "/" right after
/// the '/' that ends the prefix of the index makes a "//". The hierarchical
/// sorting groups the entries of an index by level, and other internal keys
/// sort between the groups: here, the entries of a second index, and the
/// shadow key of the ephemeral record.
#[compio::test]
async fn test_secondary_indices_get_follows_key_sorting() {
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

            for key in keys {
                let get = get_request("idx", key, KeyComparisonType::EQUAL);
                let response = read_one(&lc, get).await;
                assert_eq!(got(&response), found(key, key), "{key_sorting:?} {key:?}");
            }
            for comparison in comparisons {
                for query in queries {
                    let context = format!("{key_sorting:?} {comparison:?} {query:?}");
                    let of_keys = GetRequest {
                        secondary_index_name: None,
                        ..get_request("", query, comparison)
                    };
                    let gets = vec![of_keys, get_request("idx", query, comparison)];
                    let responses = read_all(&lc, gets).await.unwrap();
                    let [of_keys, through_index]: [GetResponse; 2] = responses.try_into().unwrap();
                    assert_eq!(of_keys.status, through_index.status, "{context}");
                    assert_eq!(of_keys.key, through_index.key, "{context}");
                    let secondary_key = &through_index.secondary_index_key;
                    assert_eq!(&of_keys.key, secondary_key, "{context}");
                }
            }
            lc.close().await.unwrap();
        })
        .await;
    }
}

/// A get through an index skips the entries of the secondary keys that extend
/// the requested one with the separator, which sort among the entries of the
/// key, in either key sorting: the entries of "a\x01" sort before the one of
/// "a", and the ones of "a\x01x" after it.
#[compio::test]
async fn test_secondary_index_get_skips_entries_of_longer_secondary_keys() {
    for key_sorting in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async |env| {
            let lc = env.leader_with(key_sorting, &[]).await;
            let records = [
                ("/a", "a"),
                ("/b", "a\x01"),
                ("/c", "a\x01x"),
                ("/d", "b\x01"),
            ];
            let write = records.map(|(key, secondary_key)| PutRequest {
                secondary_indexes: vec![index("my-idx", secondary_key)],
                ..put(key, key)
            });
            lc.write_and_wait(puts(write.into())).await.unwrap();

            let cases = [
                (KeyComparisonType::EQUAL, "a", Some("/a")),
                (KeyComparisonType::FLOOR, "a", Some("/a")),
                (KeyComparisonType::CEILING, "a", Some("/a")),
                (KeyComparisonType::EQUAL, "a\x01", Some("/b")),
                (KeyComparisonType::EQUAL, "a\x01x", Some("/c")),
                // Without entries of the key, the get goes on from the
                // requested key
                (KeyComparisonType::CEILING, "b", Some("/d")),
                (KeyComparisonType::EQUAL, "b", None),
                (KeyComparisonType::EQUAL, "0", None),
            ];
            for (comparison, key, expected) in cases {
                let response = read_one(&lc, get_request("my-idx", key, comparison)).await;
                let found_key = got(&response).map(|(key, _)| key);
                let context = format!("{key_sorting:?} {comparison:?} {key:?}");
                assert_eq!(found_key.as_deref(), expected, "{context}");
            }
            lc.close().await.unwrap();
        })
        .await;
    }
}

/// A get through an index with HIGHER steps past the entries of the requested
/// key, which many records share, in either key sorting.
#[compio::test]
async fn test_secondary_indices_get_higher_skips_shared_secondary_key() {
    for key_sorting in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async |env| {
            let lc = env.leader_with(key_sorting, &[]).await;
            // Many records share the secondary key "m", with one record on
            // each side of it
            let shared = (0..50).map(|i| (format!("m-{i:02}"), "m"));
            let records = [("l".to_owned(), "l"), ("n".to_owned(), "n")];
            let write = records
                .into_iter()
                .chain(shared)
                .map(|(key, secondary_key)| PutRequest {
                    secondary_indexes: vec![index("idx", secondary_key)],
                    ..put(&key, &key)
                });
            lc.write_and_wait(puts(write.collect())).await.unwrap();

            let cases = [
                ("l", found("m-00", "m")),
                ("m", found("n", "n")),
                ("n", None),
            ];
            for (key, expected) in cases {
                let get = get_request("idx", key, KeyComparisonType::HIGHER);
                let response = read_one(&lc, get).await;
                let context = format!("{key_sorting:?} higher than {key:?}");
                assert_eq!(got(&response), expected, "{context}");
            }
            lc.close().await.unwrap();
        })
        .await;
    }
}

/// A get through an index with HIGHER finds the key that extends the
/// requested one with the separator, whose entry sorts among the entries of
/// the requested key, in either key sorting: it can't seek past the end of
/// those.
#[compio::test]
async fn test_secondary_index_get_higher_returns_longer_key_with_separator() {
    for key_sorting in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async |env| {
            let lc = env.leader_with(key_sorting, &[]).await;
            let records = [("/a", "a"), ("/c", "a\x01x"), ("/d", "b")];
            let write = records.map(|(key, secondary_key)| PutRequest {
                secondary_indexes: vec![index("idx", secondary_key)],
                ..put(key, key)
            });
            lc.write_and_wait(puts(write.into())).await.unwrap();

            let get = get_request("idx", "a", KeyComparisonType::HIGHER);
            let response = read_one(&lc, get).await;
            assert_eq!(got(&response), found("/c", "a\x01x"), "{key_sorting:?}");
            lc.close().await.unwrap();
        })
        .await;
    }
}
