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
use crate::db::Notifications;
use crate::db::kvstore::WriteBatch;
use oxia_common::feature::Features;
use oxia_proto::io::oxia::proto::v1::PutRequestView;
use oxia_proto::io::oxia::proto::v1::Status;
use oxia_proto::proto::StorageEntryView;
use oxia_proto::replication::Feature;

use std::path::PathBuf;
use std::task::Poll;

use buffa::{Message, MessageView};
use oxia_common::compare::Encoder;
use oxia_common::crc::Checksum;
use oxia_common::feature::SUPPORTED;
use oxia_proto::io::oxia::proto::v1::{DeleteRequest, PutRequest, WriteRequest, WriteResponse};
use oxia_proto::proto::{LogEntryValue, StorageEntry};
use oxia_proto::replication::{LogEntry, LogEntryView};
#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;
use roble::roble_format::files::{FileType, parse_filename};
use roble::roble_format::record::RecordReader;
use roble::sim::SimFs;

use super::*;
use crate::controller::lead::secondary_indexes::keys::*;
use crate::controller::lead::secondary_indexes::tests::*;
use crate::controller::lead::tests::{
    Write, assert_writes, index_key_of, keys, new_kv, put_records, session_of, shadow_of,
};
use crate::controller::statemachine::apply_log_entry;
use crate::db::Db;
use crate::db::kvstore::{IteratorOpts, Kv};
use oxia_runtime::dst;

use crate::db::tests::{
    GO_BATCH_FEATURES, NAMESPACE, Stores, compute, feature_enable, go_batches, index, poll_now,
    put, put_statuses, puts, simulate, text, write_with,
};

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
    dst::test(|runtime| async move {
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
            let stores = Stores::new(runtime.clone(), false);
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
        }
    });
}

/// With FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED, a put that overwrites a
/// record deletes only the entries of the indexes that it drops, and writes
/// only those of the indexes that it adds. Without the feature, it deletes
/// and writes again all the entries, as the servers that don't support the
/// feature do. Either way, the record ends up with the entries of its new
/// indexes.
#[test]
fn test_secondary_indices_overwrite_skips_unchanged_entries() {
    dst::test(|runtime| async move {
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
                {
                    let stores = Stores::new(runtime.clone(), false);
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
                }
            }
        }
    });
}

/// A put over a record writes what it does to the sessions, then to the
/// indexes: it deletes the entries of the record, in their order, then writes
/// its own, in theirs. With FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED, it deletes
/// only the entries that the record drops, then writes only those that it
/// adds, in the same orders. The writes are in the bytes of the batch, which
/// feed the checksum. Not in the Go tests, whose golden batches check it.
#[test]
fn test_wrapper_update_callback_on_put_deletes_then_writes_in_order() {
    simulate(async move |stores| {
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
    simulate(async move |stores| {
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
    simulate(async move |stores| {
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
    simulate(async move |stores| {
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
#[cfg_attr(compio_sim, ignore = "sim: asserts what varies across seeds")]
fn test_wrapper_update_callback_allocations() {
    simulate(async move |stores| {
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
    let entries = entries.to_vec();
    compute(true, async move |stores| {
        let db = Db::open(&stores.factory, NAMESPACE, GOLDEN_SHARD, Some(encoder))
            .await
            .unwrap();
        let mut callback = WrapperUpdateCallback::default();
        let mut response = WriteResponse::default();
        for entry in &entries {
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
