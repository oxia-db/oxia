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

use std::path::PathBuf;
use std::task::Poll;

use buffa::{EnumValue, Message, MessageView};
use oxia_common::compare::Encoder;
use oxia_common::crc::Checksum;
use oxia_common::feature::SUPPORTED;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRangeRequest, DeleteRequest, GetRequest, ListRequest, PutRequest, RangeScanRequest,
    WriteRequest, WriteResponse,
};
use oxia_proto::proto::{LogEntryValue, StorageEntry};
use oxia_proto::replication::{LogEntry, LogEntryView};
#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;
use roble::roble_format::files::{FileType, parse_filename};
use roble::roble_format::record::RecordReader;
use roble::sim::SimFs;

use super::*;
use crate::controller::lead::tests::{
    Write, assert_writes, index_key_of, keys, new_kv, put_records, session_of, shadow_of,
};
use crate::controller::statemachine::apply_log_entry;
use crate::db::Db;
use crate::db::kvstore::{IteratorOpts, Kv};
use crate::db::tests::{
    GO_BATCH_FEATURES, NAMESPACE, Stores, feature_enable, get, go_batches, index, list, poll_now,
    put, put_statuses, puts, range_scan, simulate, simulate_with_wal, status, text, write_with,
};

/// The session of the tests.
const SESSION_ID: i64 = 12345;

/// The key of the records of the tests.
const KEY: &[u8] = b"/record";

/// The time of the first golden entry, in milliseconds:
/// 2026-01-01T00:00:00Z.
const GOLDEN_TIMESTAMP: u64 = 1_767_225_600_000;

/// The shard of the golden entries.
const GOLDEN_SHARD: i64 = 1;

/// The key sortings of the golden batches.
const GOLDEN_ENCODERS: [Encoder; 2] = [Encoder::Hierarchical, Encoder::Natural];

/// The features that change no batch of the golden entries: they change the
/// batches of a split child only, or none.
const FEATURES_WITHOUT_BATCHES: [Feature; 3] = [
    Feature::FEATURE_SPLIT_DEFERRED_FILTER,
    Feature::FEATURE_COMMIT_ADVERTISEMENT,
    Feature::FEATURE_RANGE_END_INCLUSIVE,
];

/// With FEATURE_SECONDARY_INDEX_NAME_VALIDATION, a put fails with
/// INVALID_ARGUMENT if the name of one of its indexes has a '/'.
#[test]
fn test_secondary_index_name_validation() {
    let cases = [
        (
            "validation disabled",
            false,
            vec![index("tenant/users", "")],
            Status::OK,
        ),
        ("no indexes", true, vec![], Status::OK),
        (
            "valid index name",
            true,
            vec![index("tenant", "users/email")],
            Status::OK,
        ),
        (
            "invalid index name",
            true,
            vec![index("tenant/users", "email")],
            Status::INVALID_ARGUMENT,
        ),
        (
            "invalid later index name",
            true,
            vec![index("tenant", "email"), index("tenant/users", "email")],
            Status::INVALID_ARGUMENT,
        ),
    ];
    let callback = WrapperUpdateCallback::default();
    for (name, enabled, secondary_indexes, expected) in cases {
        let mut features = Features::NONE;
        if enabled {
            features.insert(Feature::FEATURE_SECONDARY_INDEX_NAME_VALIDATION);
        }
        let request = PutRequest {
            secondary_indexes,
            ..Default::default()
        };
        let bytes = request.encode_to_vec();
        let view = PutRequestView::decode_view(&bytes).unwrap();
        assert_eq!(callback.validate_put(&view, features), expected, "{name}");
    }
}

/// The end of a session deletes the entries of the indexes of its ephemeral
/// records with FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP, and leaves them
/// otherwise, which the lists through the indexes return. The test reads the
/// entries from the store too. The session is the key of the session that the
/// session manager writes, without the manager.
#[test]
fn test_secondary_indices_session_end() {
    let entry = |name, secondary_key, key: &[u8]| text(&index_key_of(key, name, secondary_key));
    let cases = [
        (
            "feature enabled",
            vec![Feature::FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP],
            vec![entry("my-idx", "1", b"/persistent")],
            vec!["/persistent"],
            vec![],
        ),
        (
            "feature disabled",
            vec![],
            vec![
                entry("my-idx", "0", b"/ephemeral"),
                entry("my-idx", "1", b"/persistent"),
                entry("other-idx", "0", b"/ephemeral"),
            ],
            vec!["/ephemeral", "/persistent"],
            vec!["/ephemeral"],
        ),
    ];
    for (name, features, entries, my_index, other_index) in cases {
        simulate(async |stores| {
            let db = stores.open(Encoder::Hierarchical).await;
            for &feature in &features {
                db.enable_feature(feature);
            }
            let mut callback = WrapperUpdateCallback::default();
            let session = session_of(SESSION_ID);
            let setup = puts(vec![put(&session, "")]);
            write_with(&db, &setup, 0, 0, &mut callback).await.unwrap();
            let write = puts(vec![
                PutRequest {
                    session_id: Some(SESSION_ID),
                    secondary_indexes: vec![index("my-idx", "0"), index("other-idx", "0")],
                    ..put("/ephemeral", "0")
                },
                PutRequest {
                    secondary_indexes: vec![index("my-idx", "1")],
                    ..put("/persistent", "1")
                },
            ]);
            let response = write_with(&db, &write, 1, 0, &mut callback).await.unwrap();
            assert_eq!(put_statuses(&response), [Status::OK; 2], "{name}");
            let end = WriteRequest {
                deletes: vec![DeleteRequest {
                    key: session,
                    ..Default::default()
                }],
                ..Default::default()
            };
            write_with(&db, &end, 2, 0, &mut callback).await.unwrap();

            // The ephemeral record goes with its session
            let mut expected = entries;
            expected.push("/persistent".to_string());
            expected.sort();
            assert_eq!(keys(&db).await, expected, "{name}");
            let list = |index| list_request(Some(index), "", b"\xff", false);
            assert_eq!(list_index(&db, &list("my-idx")).await, my_index, "{name}");
            assert_eq!(
                list_index(&db, &list("other-idx")).await,
                other_index,
                "{name}"
            );
            db.close().await.unwrap();
        });
    }
}

/// With FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED, a put that overwrites a
/// record deletes only the entries of the indexes that it drops, and writes
/// only those of the indexes that it adds. Without the feature, it deletes
/// and writes again all the entries, as the servers that don't support the
/// feature do. Either way, the record ends up with the entries of its new
/// indexes.
#[test]
fn test_secondary_indices_overwrite_skips_unchanged_entries() {
    let (a, b, c) = (("idx", "a"), ("idx", "b"), ("other-idx", "a"));
    // Index names could have a '/' before
    // FEATURE_SECONDARY_INDEX_NAME_VALIDATION: these two indexes give a record
    // the same entry
    let (slash_in_name, slash_in_key) = (("x/y", "z"), ("x", "y/z"));
    // The indexes of the record, those of the put that overwrites it, and how
    // many writes the overwrite holds with the feature
    let cases: [(&str, Indexes<'_>, Indexes<'_>, u32); 9] = [
        ("same indexes", &[a, c], &[a, c], 0),
        ("reordered", &[a, c], &[c, a], 0),
        ("changed", &[a, c], &[b, c], 2),
        ("dropped", &[a, c], &[c], 1),
        ("added", &[c], &[a, c], 1),
        ("all dropped", &[a, c], &[], 2),
        ("duplicate", &[a, a], &[a], 0),
        ("same entry", &[slash_in_name], &[slash_in_key], 0),
        (
            "same entry kept",
            &[slash_in_name, slash_in_key],
            &[slash_in_key],
            0,
        ),
    ];
    let indexes = |indexes: Indexes<'_>| -> Vec<_> {
        indexes
            .iter()
            .map(|&(name, key)| index(name, key))
            .collect()
    };
    for (name, existing, updated, writes) in cases {
        for skip_unchanged in [true, false] {
            let context = format!("{name}/feature={skip_unchanged}");
            simulate(async |stores| {
                let kv = new_kv(&stores, 1, Encoder::Hierarchical).await;
                let mut features = Features::NONE;
                if skip_unchanged {
                    features.insert(Feature::FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED);
                }
                let mut callback = WrapperUpdateCallback::default();
                let record = |indexes| PutRequest {
                    secondary_indexes: indexes,
                    ..put(KEY, "")
                };
                put_and_commit(
                    &kv,
                    &mut callback,
                    &record(indexes(existing)),
                    None,
                    features,
                )
                .await;
                let existing_entry = StorageEntry {
                    secondary_indexes: indexes(existing),
                    ..Default::default()
                };
                let overwrite = record(indexes(updated));
                let count = put_and_commit(
                    &kv,
                    &mut callback,
                    &overwrite,
                    Some(&existing_entry),
                    features,
                )
                .await;
                let expected = if skip_unchanged {
                    writes
                } else {
                    (existing.len() + updated.len()) as u32
                };
                assert_eq!(count, expected, "{context}");

                let entry = |&(name, key)| format!("__oxia/idx/{name}/{key}\\x01%2Frecord");
                let mut expected: Vec<String> = updated.iter().map(entry).collect();
                expected.sort();
                assert_eq!(index_entries(&kv).await, expected, "{context}");
                kv.close().await.unwrap();
            });
        }
    }
}

/// A put over a record writes what it does to the sessions, then to the
/// indexes: it deletes the entries of the record, in their order, then writes
/// its own, in theirs. With FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED, it deletes
/// only the entries that the record drops, then writes only those that it
/// adds, in the same orders. The writes are in the bytes of the batch, which
/// feed the checksum. Not in the Go tests, whose golden batches check it.
#[test]
fn test_wrapper_update_callback_on_put_deletes_then_writes_in_order() {
    simulate(async |stores| {
        let kv = new_kv(&stores, 1, Encoder::Hierarchical).await;
        put_records(&kv, &[(&session_of(SESSION_ID), b"")]).await;
        // Neither list is sorted, so that the order of the writes follows
        // theirs
        let existing = StorageEntry {
            session_id: Some(SESSION_ID),
            secondary_indexes: vec![index("i", "x"), index("i", "w"), index("i", "y")],
            ..Default::default()
        };
        let put = PutRequest {
            session_id: Some(SESSION_ID),
            secondary_indexes: vec![index("i", "z"), index("i", "y"), index("i", "v")],
            ..put(KEY, "v")
        };
        let shadow = || shadow_of(SESSION_ID, KEY);
        let delete = |key| Write::Delete(index_key_of(KEY, "i", key));
        let write = |key| Write::Put(index_key_of(KEY, "i", key));
        let all = vec![
            Write::Delete(shadow()),
            Write::Put(shadow()),
            delete("x"),
            delete("w"),
            delete("y"),
            write("z"),
            write("y"),
            write("v"),
        ];
        let changed = vec![
            Write::Delete(shadow()),
            Write::Put(shadow()),
            delete("x"),
            delete("w"),
            write("z"),
            write("v"),
        ];
        let skip_unchanged = [Feature::FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED];
        let cases = [
            ("all", Features::NONE, all),
            ("changed", skip_unchanged.into_iter().collect(), changed),
        ];
        let mut callback = WrapperUpdateCallback::default();
        for (name, features, writes) in cases {
            let mut batch = kv.write_batch();
            let status =
                callback_on_put(&mut callback, &mut batch, &put, Some(&existing), features)
                    .await
                    .unwrap();
            assert_eq!(status, Status::OK, "{name}");
            assert_writes(&kv, &batch, &writes, name);
        }
    });
}

/// A sequential put gives the shadow key and the entries of the indexes to
/// the record at the key that its sequence generates, not at its own. Not in
/// the Go tests.
#[test]
fn test_wrapper_update_callback_on_put_uses_generated_key() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let mut callback = WrapperUpdateCallback::default();
        let session = session_of(SESSION_ID);
        write_with(&db, &puts(vec![put(&session, "")]), 0, 0, &mut callback)
            .await
            .unwrap();
        let sequential = PutRequest {
            partition_key: Some(b"x".to_vec()),
            sequence_key_delta: vec![1],
            session_id: Some(SESSION_ID),
            secondary_indexes: vec![index("idx", "s")],
            ..put("s", "v")
        };
        let response = write_with(&db, &puts(vec![sequential]), 1, 0, &mut callback)
            .await
            .unwrap();
        let key = response.puts[0].key.clone().unwrap();
        assert_eq!(key, b"s-00000000000000000001");

        let mut expected = [
            key.clone(),
            index_key_of(&key, "idx", "s"),
            session,
            shadow_of(SESSION_ID, &key),
        ]
        .map(|key| text(&key));
        expected.sort();
        assert_eq!(keys(&db).await, expected);
        db.close().await.unwrap();
    });
}

/// An ephemeral put of a session that doesn't exist fails with
/// SESSION_DOES_NOT_EXIST before it deletes the entries of the record that it
/// overwrites, or writes its own. Not in the Go tests.
#[test]
fn test_wrapper_update_callback_on_put_stops_at_session_failure() {
    simulate(async |stores| {
        let kv = new_kv(&stores, 1, Encoder::Hierarchical).await;
        let existing = StorageEntry {
            secondary_indexes: vec![index("idx", "x")],
            ..Default::default()
        };
        let put = PutRequest {
            session_id: Some(SESSION_ID),
            secondary_indexes: vec![index("idx", "y")],
            ..put(KEY, "v")
        };
        let mut callback = WrapperUpdateCallback::default();
        let mut batch = kv.write_batch();
        let status = callback_on_put(
            &mut callback,
            &mut batch,
            &put,
            Some(&existing),
            Features::NONE,
        )
        .await
        .unwrap();
        assert_eq!(status, Status::SESSION_DOES_NOT_EXIST);
        assert_writes(&kv, &batch, &[], "session ended");
    });
}

/// The deletion of a record deletes its shadow key, if it is ephemeral, then
/// the entries of its indexes, in their order. Not in the Go tests.
#[test]
fn test_wrapper_update_callback_on_delete_deletes_shadow_then_entries() {
    simulate(async |stores| {
        let kv = new_kv(&stores, 1, Encoder::Hierarchical).await;
        let entry = StorageEntry {
            session_id: Some(SESSION_ID),
            secondary_indexes: vec![index("idx", "y"), index("idx", "x")],
            ..Default::default()
        };
        let mut callback = WrapperUpdateCallback::default();
        let mut batch = kv.write_batch();
        let bytes = entry.encode_to_vec();
        let view = StorageEntryView::decode_view(&bytes).unwrap();
        let notifications = &mut Notifications::default();
        callback
            .on_delete(&mut batch, notifications, KEY, &view, Features::NONE)
            .await
            .unwrap();
        let writes = [
            Write::Delete(shadow_of(SESSION_ID, KEY)),
            Write::Delete(index_key_of(KEY, "idx", "y")),
            Write::Delete(index_key_of(KEY, "idx", "x")),
        ];
        assert_writes(&kv, &batch, &writes, "ephemeral");
    });
}

/// Once its buffers have grown, the callback allocates nothing of its own
/// (D39): as many bytes as the same reads and writes of a batch, in the same
/// order, with the same keys, which allocate. It covers the puts, with and
/// without FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED, and the deletions of the
/// records; not the end of a session, which reads each of its records. Not in
/// the Go tests.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_wrapper_update_callback_allocations() {
    simulate(async |stores| {
        let kv = new_kv(&stores, 1, Encoder::Natural).await;
        let session = session_of(SESSION_ID);
        put_records(&kv, &[(&session, b"")]).await;
        // An ephemeral put over a record of its session, which changes an
        // index
        let existing_bytes = StorageEntry {
            session_id: Some(SESSION_ID),
            secondary_indexes: vec![index("idx", "x"), index("idx", "y")],
            ..Default::default()
        }
        .encode_to_vec();
        let existing = StorageEntryView::decode_view(&existing_bytes).unwrap();
        let put_bytes = PutRequest {
            session_id: Some(SESSION_ID),
            secondary_indexes: vec![index("idx", "y"), index("idx", "z")],
            ..put(KEY, "v")
        }
        .encode_to_vec();
        let put = PutRequestView::decode_view(&put_bytes).unwrap();
        let shadow = shadow_of(SESSION_ID, KEY);
        let [x, y, z] = ["x", "y", "z"].map(|key| index_key_of(KEY, "idx", key));
        let skip_unchanged = [Feature::FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED];
        let notifications = &mut Notifications::default();
        let mut callback = WrapperUpdateCallback::default();

        let raw_put =
            async |batch: &mut WriteBatch<'_, SimFs>, skip: bool| -> Result<(), DbError> {
                batch.get(&session).await?;
                batch.delete(&shadow)?;
                batch.put(&shadow, &[])?;
                batch.delete(&x)?;
                if !skip {
                    batch.delete(&y)?;
                    batch.put(&y, &[])?;
                }
                batch.put(&z, &[])
            };
        for skip in [false, true] {
            let features = match skip {
                true => skip_unchanged.into_iter().collect(),
                false => Features::NONE,
            };
            let mut on_put = |batch: &mut WriteBatch<'_, SimFs>| {
                poll_now(callback.on_put(
                    batch,
                    notifications,
                    KEY,
                    &put,
                    Some(&existing),
                    features,
                ))
            };
            // Once to grow the buffers
            assert!(on_put(&mut kv.write_batch()).is_ready());
            let mut batch = kv.write_batch();
            let (n, poll) = allocated_bytes(|| on_put(&mut batch));
            assert!(matches!(poll, Poll::Ready(Ok(status)) if status == Status::OK));
            let mut raw = kv.write_batch();
            let (raw_n, poll) = allocated_bytes(|| poll_now(raw_put(&mut raw, skip)));
            assert!(matches!(poll, Poll::Ready(Ok(()))));
            assert_eq!(n, raw_n, "skip unchanged: {skip}");
            assert_eq!(batch.checksum(Checksum(0)), raw.checksum(Checksum(0)));
        }

        let raw_delete = |batch: &mut WriteBatch<'_, SimFs>| -> Result<(), DbError> {
            batch.delete(&shadow)?;
            batch.delete(&x)?;
            batch.delete(&y)
        };
        let mut on_delete = |batch: &mut WriteBatch<'_, SimFs>| {
            poll_now(callback.on_delete(batch, notifications, KEY, &existing, Features::NONE))
        };
        assert!(on_delete(&mut kv.write_batch()).is_ready());
        let mut batch = kv.write_batch();
        let (n, poll) = allocated_bytes(|| on_delete(&mut batch));
        assert!(matches!(poll, Poll::Ready(Ok(()))));
        let mut raw = kv.write_batch();
        let (raw_n, result) = allocated_bytes(|| raw_delete(&mut raw));
        assert!(result.is_ok());
        assert_eq!(n, raw_n);
        assert_eq!(batch.checksum(Checksum(0)), raw.checksum(Checksum(0)));
    });
}

/// The secondary indexes of a record or of a put, by their name and their
/// secondary key.
type Indexes<'a> = &'a [(&'a str, &'a str)];

/// The batches that a replica commits as it applies the golden entries with
/// the callback are those that the Go database commits, byte for byte, with
/// either key sorting and the features that each release enables: the
/// batches feed the checksum, which must be the same on every replica. The
/// entries and Go's batches are the lists of Go's
/// `TestWrapperUpdateCallbackGolden`; a list without features doesn't enable
/// any, and starts at offset 1.
#[test]
fn test_wrapper_update_callback_golden() {
    for encoder in GOLDEN_ENCODERS {
        for features in GO_BATCH_FEATURES {
            let name = format!("{features}-{}.batches", encoder.name());
            let (entries, go): (Vec<_>, Vec<_>) = go_batches(&name).into_iter().unzip();
            let batches = apply_golden_entries(encoder, &entries);
            assert_eq!(batches.len(), go.len(), "{name}");
            for (line, (batch, go_batch)) in batches.iter().zip(&go).enumerate() {
                let context = format!("{name}, line {}", line + 1);
                // Go takes the bytes of a batch before its commit, which gives
                // it its sequence number
                assert_eq!(go_batch[..8], [0; 8], "{context}");
                assert_eq!(batch, go_batch, "{context}");
            }
        }
    }
}

/// The golden entries take the paths of the features: without each feature,
/// but those that change no batch, a batch of the entries differs, with one
/// key sorting at least. It checks that each feature gates the writes that
/// it changes, which the lists of the three sets of features can't tell.
#[test]
fn test_wrapper_update_callback_golden_changes_with_each_feature() {
    // The first entry of the lists of all the features enables them: the
    // test enables all but one instead, and compares the batches of the
    // others
    let lists = GOLDEN_ENCODERS.map(|encoder| {
        let name = format!("all-{}.batches", encoder.name());
        let entries: Vec<_> = go_batches(&name)
            .into_iter()
            .map(|(entry, _)| entry)
            .collect();
        let with_all = apply_golden_entries(encoder, &entries).split_off(1);
        (encoder, entries, with_all)
    });
    let mut changing = Vec::new();
    for feature in SUPPORTED {
        let without: Vec<_> = SUPPORTED.into_iter().filter(|&f| f != feature).collect();
        let changes = lists.iter().any(|(encoder, entries, with_all)| {
            let mut entries = entries.clone();
            entries[0] = feature_enable_entry(&without);
            apply_golden_entries(*encoder, &entries)[1..] != with_all[..]
        });
        if changes {
            changing.push(feature);
        }
    }
    let expected: Vec<_> = SUPPORTED
        .into_iter()
        .filter(|feature| !FEATURES_WITHOUT_BATCHES.contains(feature))
        .collect();
    assert_eq!(changing, expected);
}

/// The keys of the entry of an index are its secondary key, as the client
/// gave it, and the key of its record, escaped: the name of the index ends at
/// the first '/', and the secondary key at the last separator.
#[test]
fn test_parse_secondary_index_key() {
    let primary_key = b"/primary\x01key";
    let mut escaped = Vec::new();
    path_escape(primary_key, &mut escaped);
    let cases: [(&str, &[u8], &[u8]); 6] = [
        ("standard", b"index/secondary", b"secondary"),
        (
            "separator in secondary key",
            b"index/first\x01second",
            b"first\x01second",
        ),
        ("empty secondary key", b"index/", b""),
        (
            "newline in secondary key",
            b"index/first\nsecond",
            b"first\nsecond",
        ),
        (
            "slash in secondary key",
            b"index/first/second",
            b"first/second",
        ),
        (
            "separator in index name",
            b"in\x01dex/secondary",
            b"secondary",
        ),
    ];
    let mut key = Vec::new();
    for (name, index_and_secondary_key, secondary_key) in cases {
        let entry = [INDEX_KEY_PREFIX, index_and_secondary_key, b"\x01", &escaped].concat();
        let parsed = parse_secondary_index_key(&entry, &mut key).unwrap();
        assert_eq!(parsed, Some(secondary_key), "{name}");
        assert_eq!(key, primary_key, "{name}");
    }
}

/// A key without a separator after the name of its index, or without a '/'
/// that ends the name, or that isn't the key of an index, is not the key of
/// an entry. One whose key of a record doesn't unescape fails.
#[test]
fn test_parse_secondary_index_key_rejects_malformed_key() {
    let mut key = Vec::new();
    for entry in [
        &b"__oxia/idx/index/secondary"[..],
        // The only separator is in the index name
        b"__oxia/idx/in\x01dex/secondary",
        // No '/' ends the index name
        b"__oxia/idx/index\x01primary",
        b"__oxia/session/index/secondary\x01primary",
    ] {
        let parsed = parse_secondary_index_key(entry, &mut key).unwrap();
        assert_eq!(parsed, None, "{}", text(entry));
    }

    let entry = b"__oxia/idx/index/secondary\x01%zz";
    let err = parse_secondary_index_key(entry, &mut key).unwrap_err();
    assert!(matches!(&err, DbError::InvalidIndexEntryKey { key } if key == entry));
    assert_eq!(
        err.to_string(),
        r"invalid secondary index key __oxia/idx/index/secondary\x01%zz"
    );
}

/// A list through an index returns the keys of the records whose secondary
/// key is in its range, until they are deleted, one by one or by a range.
#[test]
fn test_secondary_indices_list() {
    simulate(async |stores| {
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
    simulate(async |stores| {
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
    simulate(async |stores| {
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

#[test]
fn test_secondary_index_get_checks_the_keys_that_the_requested_key_extends_on_split_child() {
    use crate::controller::lead::leader_controller::split_deferred_filter::tests::{
        index, index_get, new_split_child_db, split_keys_with,
    };
    crate::controller::lead::leader_controller::tests::simulate(async |env| {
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
        simulate(async |stores| {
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

    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        let compare_keys = |a: &str, b: &str| {
            let (mut a_buf, mut b_buf) = (Vec::new(), Vec::new());
            let a = encoder.encode(a.as_bytes(), &mut a_buf);
            a.cmp(encoder.encode(b.as_bytes(), &mut b_buf))
        };
        simulate(async |stores| {
            let db = stores.open(encoder).await;
            let mut callback = WrapperUpdateCallback::default();
            let session = session_of(SESSION_ID);
            write_with(&db, &puts(vec![put(&session, "")]), 0, 0, &mut callback)
                .await
                .unwrap();
            let indexed = records.iter().map(|(key, secondary_key)| PutRequest {
                session_id: (key == ephemeral).then_some(SESSION_ID),
                secondary_indexes: vec![index("idx", secondary_key), index("other", secondary_key)],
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
        });
    }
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
    simulate(async |stores| {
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

/// A list or a range scan through an index fails when a read of the disk
/// fails: as it starts, or as it moves, which reads the next entries and, for
/// a range scan, their records. It is then on no entry. A get through an index
/// fails as its reads do too: a FLOOR that fails its seek doesn't go on to the
/// entry before, which Go's did once, nor does a LOWER that fails to read the
/// entries of a shorter key answer with the entry before the search key. Go
/// fails the making of the iterator and the reads of the records with a hook
/// on the database; making a prefix iterator reads nothing here, as for
/// TestDBKeyPrefixIteratorFailsWhenScanFails. The secondary keys and the
/// values are long, so that each entry and each record takes reads of its
/// own. The entries of the index "a" sort first, and fill the block that the
/// open of the database reads after its features: the list reads its first
/// entry from the disk too.
#[test]
fn test_secondary_index_reads_fail_on_read_error() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let long = "x".repeat(100_000);
        let records = (0..3).map(|i| PutRequest {
            secondary_indexes: vec![
                index("a", &format!("a{i}{long}")),
                index("idx", &format!("s{i}{long}")),
            ],
            ..put(format!("/{i}"), &long)
        });
        let mut callback = WrapperUpdateCallback::default();
        write_with(&db, &puts(records.collect()), 0, 0, &mut callback)
            .await
            .unwrap();
        // The entries and the records go to the disk
        db.close().await.unwrap();

        let list = list_request(Some("idx"), "s", "t", false);
        let list_failures =
            read_failures(&stores, async |db| try_list_index(db, &list).await).await;
        let scan = scan_request(Some("idx"), "s", "t", false);
        let scan_failures =
            read_failures(&stores, async |db| try_scan_index(db, &scan).await).await;
        for at in [FailedAt::Start, FailedAt::Move] {
            // A range scan also fails on the reads of the records
            let listed = failed_at(&list_failures, at);
            let scanned = failed_at(&scan_failures, at);
            let context = format!("{at:?}: {list_failures:?} {scan_failures:?}");
            assert!(0 < listed && listed < scanned, "{context}");
        }
        for (comparison, key) in [
            (KeyComparisonType::EQUAL, format!("s1{long}")),
            (KeyComparisonType::FLOOR, format!("s1{long}")),
            // The walk back from the search key finds the entry of "/0", and
            // then LOWER reads the entries of the secondary key of "/1", which
            // the requested key extends
            (KeyComparisonType::LOWER, format!("s1{long}\x01")),
        ] {
            let get = get_request("idx", key, comparison);
            let get_failures = read_failures(&stores, async |db| {
                let response = get_index(db, &get).await;
                response.map_err(|err| (FailedAt::Start, err))
            })
            .await;
            assert!(!get_failures.is_empty(), "{comparison:?}");
        }
    });
}

/// A list through an index fails on an entry whose key doesn't hold a
/// secondary key and the escaped key of a record, as it moves onto it, and is
/// then on no entry. Go's iterator panics as it reads the keys of such an
/// entry. Not in the Go tests otherwise.
#[test]
fn test_secondary_index_list_fails_on_malformed_entry() {
    simulate(async |stores| {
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

/// Once its buffers have grown, a list through an index allocates nothing of
/// its own as it moves (D39), over a range with an inclusive end too, which
/// seeks to the entries of its end key and skips those of the keys that
/// extend it: as many bytes as the same moves of its prefix iterator. A range
/// scan allocates as it moves what the list does and the read of the record
/// of the entry does. Not in the Go tests.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_secondary_index_reads_allocations() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        // In the order of their entries. The first is the longest, so that its
        // keys grow the buffers
        let records = [
            ("/aaaaaaaa", "aaaaaaaa"),
            // Between the end bound of "b" and the entries of "b"
            ("/b", "b\x00"),
            ("/c", "b"),
            // Extends "b" with the separator
            ("/d", "b\x01x"),
        ];
        let write = records.map(|(key, secondary_key)| PutRequest {
            secondary_indexes: vec![index("idx", secondary_key)],
            ..put(key, "v")
        });
        let mut callback = WrapperUpdateCallback::default();
        write_with(&db, &puts(write.into()), 0, 0, &mut callback)
            .await
            .unwrap();

        // To the entry of "/c", seeking past the one of "/b", then past the
        // end, skipping the one of "/d"
        let bytes = list_request(Some("idx"), "a", "b", true).encode_to_vec();
        let view = ListRequestView::decode_view(&bytes).unwrap();
        let mut it = secondary_index_list(&db, &view).await.unwrap();
        assert_eq!(it.key(), b"/aaaaaaaa");
        let (to_c, moved) = allocated_bytes(|| poll_now(it.next()));
        assert!(matches!(moved, Poll::Ready(Ok(true))));
        assert_eq!(it.key(), b"/c");
        let (past_end, moved) = allocated_bytes(|| poll_now(it.next()));
        assert!(matches!(moved, Poll::Ready(Ok(false))));
        drop(it);

        // The same moves of its prefix iterator
        let prefix = b"__oxia/idx/idx/";
        let mut raw = db
            .key_prefix_iterator(prefix, b"__oxia/idx/idx/b\x02")
            .unwrap();
        let start = poll_now(raw.seek_ge(b"__oxia/idx/idx/a"));
        assert!(matches!(start, Poll::Ready(Ok(true))));
        let (raw_to_c, moved) = allocated_bytes(|| {
            let _ = poll_now(raw.next());
            poll_now(raw.seek_ge(b"__oxia/idx/idx/b\x01"))
        });
        assert!(matches!(moved, Poll::Ready(Ok(true))));
        assert_eq!(raw.key(), b"__oxia/idx/idx/b\x01%2Fc");
        let (raw_past_end, moved) = allocated_bytes(|| {
            let _ = poll_now(raw.next());
            poll_now(raw.next())
        });
        assert!(matches!(moved, Poll::Ready(Ok(false))));
        assert_eq!((to_c, past_end), (raw_to_c, raw_past_end));
        drop(raw);

        let bytes = scan_request(Some("idx"), "a", "c", false).encode_to_vec();
        let view = RangeScanRequestView::decode_view(&bytes).unwrap();
        let mut scan = secondary_index_range_scan(&db, &view).await.unwrap();
        let bytes = list_request(Some("idx"), "a", "c", false).encode_to_vec();
        let view = ListRequestView::decode_view(&bytes).unwrap();
        let mut list = secondary_index_list(&db, &view).await.unwrap();
        let mut reader = db.key_prefix_iterator(b"", b"").unwrap();
        let mut response = GetResponse::default();
        // The first record grows the buffers of the response
        let read = poll_now(reader.record(b"/aaaaaaaa", b"aaaaaaaa", true, &mut response));
        assert!(matches!(read, Poll::Ready(Ok(()))));
        for (key, secondary_key) in &records[1..] {
            let (scan_n, moved) = allocated_bytes(|| poll_now(scan.next()));
            assert!(matches!(moved, Poll::Ready(Ok(true))), "{key}");
            let (list_n, moved) = allocated_bytes(|| poll_now(list.next()));
            assert!(matches!(moved, Poll::Ready(Ok(true))), "{key}");
            let (record_n, read) = allocated_bytes(|| {
                let (key, secondary_key) = (key.as_bytes(), secondary_key.as_bytes());
                poll_now(reader.record(key, secondary_key, true, &mut response))
            });
            assert!(matches!(read, Poll::Ready(Ok(()))), "{key}");
            assert_eq!(scan.record(), &response, "{key}");
            assert_eq!(scan_n, list_n + record_n, "{key}");
        }
        drop((scan, list, reader));
        db.close().await.unwrap();
    });
}

/// A get through an index finds the entries of that index only, around the
/// edges of its entries, next to which the entries of the other indexes sort.
/// The gets reuse a working space and a response, which a get that finds no
/// entry leaves without the keys of a record.
#[test]
fn test_secondary_indices_get_bounded_to_requested_index() {
    simulate(async |stores| {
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
        simulate(async |stores| {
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
    simulate(async |stores| {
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
        simulate(async |stores| {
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

/// A get through an index with HIGHER finds the key that extends the requested
/// one with the separator, whose entry sorts among the entries of the
/// requested key, in either key sorting: it can't seek past the end of those.
/// Go runs the get through the leader controller.
#[test]
fn test_secondary_index_get_higher_returns_longer_key_with_separator() {
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async |stores| {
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
        simulate(async |stores| {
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
        simulate(async |stores| {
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
        simulate(async |stores| {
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
        simulate(async |stores| {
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
        simulate(async |stores| {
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
        simulate(async |stores| {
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
        simulate(async |stores| {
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
    simulate(async |stores| {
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

/// A get through an index seeks past the entries of each secondary key that
/// extends the requested one with the separator, rather than step through
/// them. Go counts the steps of the iterator with a hook on the database: the
/// test counts the reads of the disk, which are those of the seeks of the get
/// and of the read of its record. The keys of the records are long, so that a
/// step through their entries would read more.
#[test]
fn test_secondary_index_get_seeks_past_the_entries_of_longer_secondary_keys() {
    simulate(async |stores| {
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
    simulate(async |stores| {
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
    simulate(async |stores| {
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
        simulate(async |stores| {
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
    simulate(async |stores| {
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

/// A get through an index that finds an entry whose record is gone finds no
/// record, with the keys of the entry, as Go's does: the ends of the sessions
/// leave such entries without FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP. Not
/// in the Go tests.
#[test]
fn test_secondary_index_get_returns_keys_of_entry_without_record() {
    simulate(async |stores| {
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

    simulate(async |stores| {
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

/// Writes to `batch` what `callback` does for `put`, over the record whose
/// entry is `existing`, if any.
async fn callback_on_put(
    callback: &mut WrapperUpdateCallback,
    batch: &mut WriteBatch<'_, SimFs>,
    put: &PutRequest,
    existing: Option<&StorageEntry>,
    features: Features,
) -> Result<Status, DbError> {
    let bytes = put.encode_to_vec();
    let view = PutRequestView::decode_view(&bytes).unwrap();
    let existing = existing.map(|entry| entry.encode_to_vec());
    let existing = existing
        .as_deref()
        .map(|bytes| StorageEntryView::decode_view(bytes).unwrap());
    let notifications = &mut Notifications::default();
    callback
        .on_put(
            batch,
            notifications,
            &put.key,
            &view,
            existing.as_ref(),
            features,
        )
        .await
}

/// Applies `put` to `kv` with `callback`, over the record whose entry is
/// `existing`, if any, and returns how many writes the callback added to its
/// batch.
async fn put_and_commit(
    kv: &Kv<SimFs>,
    callback: &mut WrapperUpdateCallback,
    put: &PutRequest,
    existing: Option<&StorageEntry>,
    features: Features,
) -> u32 {
    let mut batch = kv.write_batch();
    let status = callback_on_put(callback, &mut batch, put, existing, features)
        .await
        .unwrap();
    assert_eq!(status, Status::OK);
    let count = batch.count();
    batch.commit().await.unwrap();
    count
}

/// The keys of the entries of the indexes in `kv`, as text, sorted.
async fn index_entries(kv: &Kv<SimFs>) -> Vec<String> {
    let opts = IteratorOpts::SHOW_INTERNAL_KEYS;
    let mut it = kv.range_scan(b"", b"", opts).await.unwrap();
    let mut entries = Vec::new();
    while it.is_valid() {
        if it.key().starts_with(INDEX_KEY_PREFIX) {
            entries.push(text(it.key()));
        }
        it.next().await.unwrap();
    }
    entries.sort();
    entries
}

/// Applies `entries`, encoded log entries, to the database of the golden
/// shard with `encoder`, with one callback, and returns the batches that its
/// store commits, as its log holds them, with the sequence number that the
/// store gives each at its commit, its first 8 bytes, set to 0.
fn apply_golden_entries(encoder: Encoder, entries: &[Vec<u8>]) -> Vec<Vec<u8>> {
    simulate_with_wal(async |stores| {
        let db = Db::open(&stores.factory, NAMESPACE, GOLDEN_SHARD, Some(encoder))
            .await
            .unwrap();
        let mut callback = WrapperUpdateCallback::default();
        let mut response = WriteResponse::default();
        for entry in entries {
            let entry = LogEntryView::decode_view(entry).unwrap();
            apply_log_entry(&db, &entry, &mut callback, &mut response)
                .await
                .unwrap();
        }
        // Before the close, whose flush lets the store drop its log
        let batches = logged_batches(&stores, GOLDEN_SHARD).await;
        db.close().await.unwrap();
        batches
    })
}

/// The batches that the store of `shard` committed, in their order, as its
/// log holds them, with their sequence number set to 0.
async fn logged_batches(stores: &Stores, shard: i64) -> Vec<Vec<u8>> {
    let dir = stores.factory.database_dir(NAMESPACE, shard);
    let mut logs: Vec<(u64, PathBuf)> = Vec::new();
    for entry in stores.fs.list(&dir).await.unwrap() {
        let name = entry.name.to_str().unwrap();
        if let Some(parsed) =
            parse_filename(name).filter(|parsed| parsed.file_type == FileType::Log)
        {
            logs.push((parsed.file_num, dir.join(name)));
        }
    }
    logs.sort();
    let mut batches = Vec::new();
    for (number, path) in logs {
        let log = stores.fs.durable(&path).unwrap();
        for record in RecordReader::new(&log, u32::try_from(number).unwrap()) {
            let mut batch = record.unwrap();
            batch[..8].fill(0);
            batches.push(batch);
        }
    }
    batches
}

/// The log entry at offset 0 that enables `features`, as the leader writes
/// it before any write of its term.
fn feature_enable_entry(features: &[Feature]) -> Vec<u8> {
    let value = LogEntryValue {
        value: feature_enable(features).into(),
        ..Default::default()
    };
    LogEntry {
        term: 1,
        offset: 0,
        value: value.encode_to_vec(),
        timestamp: GOLDEN_TIMESTAMP,
        ..Default::default()
    }
    .encode_to_vec()
}

/// Where a read through an index failed: as it started, or as it moved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailedAt {
    Start,
    Move,
}

/// The request of a list of the keys from `start` up to `end`, included if
/// `end_inclusive`, through the index `index` if any.
fn list_request(
    index: Option<&str>,
    start: impl AsRef<[u8]>,
    end: impl AsRef<[u8]>,
    end_inclusive: bool,
) -> ListRequest {
    ListRequest {
        secondary_index_name: index.map(Into::into),
        start_inclusive: start.as_ref().to_vec(),
        end_exclusive: end.as_ref().to_vec(),
        end_inclusive,
        ..Default::default()
    }
}

/// The request of a range scan of the records from `start` up to `end`,
/// included if `end_inclusive`, through the index `index` if any.
fn scan_request(
    index: Option<&str>,
    start: impl AsRef<[u8]>,
    end: impl AsRef<[u8]>,
    end_inclusive: bool,
) -> RangeScanRequest {
    RangeScanRequest {
        secondary_index_name: index.map(Into::into),
        start_inclusive: start.as_ref().to_vec(),
        end_exclusive: end.as_ref().to_vec(),
        end_inclusive,
        ..Default::default()
    }
}

/// The keys of the records that `request` lists through its index, as text.
async fn list_index(db: &Db<SimFs>, request: &ListRequest) -> Vec<String> {
    try_list_index(db, request).await.unwrap()
}

/// The keys of the records that `request` lists through its index, as text,
/// or where it failed, with its error. Once it failed, it is on no entry.
async fn try_list_index(
    db: &Db<SimFs>,
    request: &ListRequest,
) -> Result<Vec<String>, (FailedAt, DbError)> {
    let bytes = request.encode_to_vec();
    let view = ListRequestView::decode_view(&bytes).unwrap();
    let mut it = secondary_index_list(db, &view)
        .await
        .map_err(|err| (FailedAt::Start, err))?;
    let mut keys = Vec::new();
    while it.is_valid() {
        keys.push(text(it.key()));
        if let Err(err) = it.next().await {
            assert!(!it.is_valid());
            return Err((FailedAt::Move, err));
        }
    }
    Ok(keys)
}

/// The records that `request` scans through its index.
async fn scan_index(db: &Db<SimFs>, request: &RangeScanRequest) -> Vec<GetResponse> {
    try_scan_index(db, request).await.unwrap()
}

/// The records that `request` scans through its index, or where it failed,
/// with its error. Once it failed, it is on no record.
async fn try_scan_index(
    db: &Db<SimFs>,
    request: &RangeScanRequest,
) -> Result<Vec<GetResponse>, (FailedAt, DbError)> {
    let bytes = request.encode_to_vec();
    let view = RangeScanRequestView::decode_view(&bytes).unwrap();
    let mut it = secondary_index_range_scan(db, &view)
        .await
        .map_err(|err| (FailedAt::Start, err))?;
    let mut records = Vec::new();
    while it.is_valid() {
        assert_eq!(it.key(), it.record().key.as_deref().unwrap());
        records.push(it.record().clone());
        if let Err(err) = it.next().await {
            assert!(!it.is_valid());
            return Err((FailedAt::Move, err));
        }
    }
    Ok(records)
}

/// The key, the secondary key and the value of each of `records`, as text:
/// the secondary key is empty for a record that a range scan of the keys
/// returns.
pub(crate) fn scanned(records: &[GetResponse]) -> Vec<(String, String, Option<String>)> {
    let text_of = |bytes: &Option<Vec<u8>>| bytes.as_deref().map(text);
    let fields = |record: &GetResponse| {
        let key = text_of(&record.key).unwrap();
        let secondary_key = text_of(&record.secondary_index_key).unwrap_or_default();
        (key, secondary_key, text_of(&record.value))
    };
    records.iter().map(fields).collect()
}

/// What [`scanned`] gives for a record at `key`, with the secondary key
/// `secondary_key` and the value `value`.
pub(crate) fn scanned_record(
    key: &str,
    secondary_key: &str,
    value: Option<&str>,
) -> (String, String, Option<String>) {
    let text_of = |s: &str| text(s.as_bytes());
    (text_of(key), text_of(secondary_key), value.map(text_of))
}

/// The puts of the records "/a" to "/e", with the values "0" to "4", which
/// are their secondary keys in the index `name`.
fn indexed_puts(name: &str) -> WriteRequest {
    let records = ["/a", "/b", "/c", "/d", "/e"].into_iter().zip(0..);
    puts(
        records
            .map(|(key, i)| PutRequest {
                secondary_indexes: vec![index(name, &i.to_string())],
                ..put(key, i.to_string())
            })
            .collect(),
    )
}

/// The write that deletes the records at `keys`.
fn deletes(keys: &[&[u8]]) -> WriteRequest {
    let delete = |key: &&[u8]| DeleteRequest {
        key: key.to_vec(),
        ..Default::default()
    };
    WriteRequest {
        deletes: keys.iter().map(delete).collect(),
        ..Default::default()
    }
}

/// Opens the database of shard 1 with empty caches: its reads go to the disk.
async fn open_cold(stores: &Stores) -> Db<SimFs> {
    Db::open(&stores.cold_factory(), NAMESPACE, 1, None)
        .await
        .unwrap()
}

/// Runs `read` again and again on the database of shard 1, opened with empty
/// caches, with the n-th operation of the filesystem failing, from the first,
/// until a run doesn't reach it. A run either returns what a run without
/// failures returns, or fails with the simulated failure. Returns where each
/// failed run failed.
async fn read_failures<T: PartialEq + std::fmt::Debug>(
    stores: &Stores,
    mut read: impl AsyncFnMut(&Db<SimFs>) -> Result<T, (FailedAt, DbError)>,
) -> Vec<FailedAt> {
    let db = open_cold(stores).await;
    let expected = read(&db).await.unwrap();
    db.close().await.unwrap();
    let mut failures = Vec::new();
    for n in 1.. {
        let db = open_cold(stores).await;
        let ops = stores.fs.ops();
        stores.fs.fail_at(n);
        let result = read(&db).await;
        stores.fs.stop_failing();
        let reached = stores.fs.ops() - ops >= n;
        match result {
            Ok(read) => assert_eq!(read, expected, "{n}"),
            Err((at, err)) => {
                assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                failures.push(at);
            }
        }
        db.close().await.unwrap();
        if !reached {
            break;
        }
    }
    failures
}

/// How many of `failures` failed at `at`.
fn failed_at(failures: &[FailedAt], at: FailedAt) -> usize {
    failures.iter().filter(|&&failure| failure == at).count()
}

/// The request of the record that `comparison` finds from `key` through the
/// index `index`, without its value.
pub(crate) fn get_request(
    index: &str,
    key: impl AsRef<[u8]>,
    comparison: KeyComparisonType,
) -> GetRequest {
    GetRequest {
        key: key.as_ref().to_vec(),
        comparison_type: comparison.into(),
        secondary_index_name: Some(index.into()),
        ..Default::default()
    }
}

/// Writes to `response` the record that `request` gets through its index, in
/// the working space `buf`.
async fn get_into(
    db: &Db<SimFs>,
    request: &GetRequest,
    buf: &mut IndexGetBuf,
    response: &mut GetResponse,
) -> Result<(), DbError> {
    let bytes = request.encode_to_vec();
    let view = GetRequestView::decode_view(&bytes).unwrap();
    secondary_index_get(db, &view, buf, response).await
}

/// The record that `request` gets through its index.
async fn get_index(db: &Db<SimFs>, request: &GetRequest) -> Result<GetResponse, DbError> {
    let mut response = GetResponse::default();
    get_into(db, request, &mut IndexGetBuf::default(), &mut response).await?;
    Ok(response)
}

/// The key of the record that `response` holds and the secondary key of its
/// entry, as text, or `None` if it holds KEY_NOT_FOUND, which has neither.
pub(crate) fn got(response: &GetResponse) -> Option<(String, String)> {
    if status(response.status) == Status::KEY_NOT_FOUND {
        let not_found = GetResponse {
            status: Status::KEY_NOT_FOUND.into(),
            ..Default::default()
        };
        assert_eq!(response, &not_found);
        return None;
    }
    assert_eq!(status(response.status), Status::OK);
    let text_of = |bytes: &Option<Vec<u8>>| text(bytes.as_deref().unwrap());
    Some((
        text_of(&response.key),
        text_of(&response.secondary_index_key),
    ))
}

/// What [`got`] returns for the record of `key` with the entry at
/// `secondary_key`.
pub(crate) fn found(key: &str, secondary_key: &str) -> Option<(String, String)> {
    Some((text(key.as_bytes()), text(secondary_key.as_bytes())))
}
