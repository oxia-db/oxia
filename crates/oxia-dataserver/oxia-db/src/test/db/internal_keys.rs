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

use std::task::Poll;

use buffa::{Message, MessageView};
use oxia_checksum::Checksum;
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::PutRequest;
use oxia_proto::proto::StorageEntry;
use oxia_rt::Runtime;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use roble::sim::SimFs;

use super::*;
use crate::Database;
use crate::kvstore::{IteratorConfig, Kv};
use crate::tests::{
    Stores, Write, assert_writes, index, index_key_of, keys, new_kv, poll_now, put, put_records,
    puts, session_of, shadow_of, simulate, text, write,
};

/// The session of the tests.
const SESSION_ID: i64 = 12345;

/// The key of the records of the tests.
const KEY: &[u8] = b"/record";

/// With FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED, a put that overwrites a
/// record deletes only the entries of the indexes that it drops, and writes
/// only those of the indexes that it adds. Without the feature, it deletes
/// and writes again all the entries, as the servers that don't support the
/// feature do. Either way, the record ends up with the entries of its new
/// indexes.
#[test]
fn test_secondary_indices_overwrite_skips_unchanged_entries() {
    Runtime::block_on_compio(|runtime| async move {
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
                    let record = |indexes| PutRequest {
                        secondary_indexes: indexes,
                        ..put(KEY, "")
                    };
                    put_and_commit(&kv, &record(indexes(existing)), None, features).await;
                    let existing_entry = StorageEntry {
                        secondary_indexes: indexes(existing),
                        ..Default::default()
                    };
                    let overwrite = record(indexes(updated));
                    let count =
                        put_and_commit(&kv, &overwrite, Some(&existing_entry), features).await;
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
    })
    .expect("compio starts");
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
        for (name, features, writes) in cases {
            let mut batch = kv.write_batch();
            let status = put_keys(&mut batch, &put, Some(&existing), features)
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
        let mut db = stores.open(Encoder::Natural).await;
        let session = session_of(SESSION_ID);
        write(&mut db, &puts(vec![put(&session, "")]), 0)
            .await
            .unwrap();
        let sequential = PutRequest {
            partition_key: Some(b"x".to_vec()),
            sequence_key_delta: vec![1],
            session_id: Some(SESSION_ID),
            secondary_indexes: vec![index("idx", "s")],
            ..put("s", "v")
        };
        let response = write(&mut db, &puts(vec![sequential]), 1).await.unwrap();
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
        let mut batch = kv.write_batch();
        let status = put_keys(&mut batch, &put, Some(&existing), Features::NONE)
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
        let mut batch = kv.write_batch();
        let bytes = entry.encode_to_vec();
        let view = StorageEntryView::decode_view(&bytes).unwrap();
        let notifications = &mut Notifications::default();
        InternalKeys::default()
            .delete(&mut batch, notifications, KEY, &view, Features::NONE)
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

/// Once its buffers have grown, it allocates nothing of its own
/// (D39): as many bytes as the same reads and writes of a batch, in the same
/// order, with the same keys, which allocate. It covers the puts, with and
/// without FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED, and the deletions of the
/// records; not the end of a session, which reads each of its records. Not in
/// the Go tests.
#[test]
#[cfg(not(target_env = "msvc"))]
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
        let mut internal_keys = InternalKeys::default();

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
                poll_now(internal_keys.put(batch, KEY, &put, Some(&existing), features))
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
            poll_now(internal_keys.delete(batch, notifications, KEY, &existing, Features::NONE))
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

/// Writes to `batch` the internal keys of the record of `put`, over the record whose entry is
/// `existing`, if any.
async fn put_keys(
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
    InternalKeys::default()
        .put(batch, &put.key, &view, existing.as_ref(), features)
        .await
}

/// Writes to `kv` the internal keys of the record of `put`, over the record whose entry is
/// `existing`, if any, and returns how many writes its batch holds.
async fn put_and_commit(
    kv: &Kv<SimFs>,
    put: &PutRequest,
    existing: Option<&StorageEntry>,
    features: Features,
) -> u32 {
    let mut batch = kv.write_batch();
    let status = put_keys(&mut batch, put, existing, features).await.unwrap();
    assert_eq!(status, Status::OK);
    let count = batch.count();
    batch.commit().await.unwrap();
    count
}

/// The keys of the entries of the indexes in `kv`, as text, sorted.
async fn index_entries(kv: &Kv<SimFs>) -> Vec<String> {
    let config = IteratorConfig::SHOW_INTERNAL_KEYS;
    let mut it = kv.range_scan(b"", b"", config).await.unwrap();
    let mut entries = Vec::new();
    while it.is_valid() {
        if it.key().starts_with(b"__oxia/idx/") {
            entries.push(text(it.key()));
        }
        it.next().await.unwrap();
    }
    entries.sort();
    entries
}
