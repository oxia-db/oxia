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

#![cfg_attr(not(test), allow(dead_code, unused_imports))]
// Test code, which the `test-util` feature builds outside `cfg(test)` too.
#![allow(
    clippy::must_use_candidate,
    clippy::unwrap_used,
    clippy::wildcard_imports
)]

//! The helpers of the tests of the leader's modules.

use oxia_compare::Encoder;
use oxia_crc::Checksum;
use oxia_url::path_escape;
use roble::sim::SimFs;

use oxia_db::kvstore::{Kv, WriteBatch};
use oxia_db::tests::{NAMESPACE, Stores, dump, text};
use oxia_db::{Db, DbError};

/// A write that a callback adds to a batch.
#[derive(Debug)]
pub(super) enum Write {
    /// The put of an empty value at the key, as of a shadow key or of the
    /// entry of an index.
    Put(Vec<u8>),
    /// The deletion of the key.
    Delete(Vec<u8>),
}

/// Opens the store of `shard`, with `encoder`.
pub(super) async fn new_kv(stores: &Stores, shard: i64, encoder: Encoder) -> Kv<SimFs> {
    let factory = &stores.factory;
    factory
        .new_kv(NAMESPACE, shard, Some(encoder))
        .await
        .unwrap()
}

/// Puts `records`, keys and values, in `kv`.
pub(super) async fn put_records(kv: &Kv<SimFs>, records: &[(&[u8], &[u8])]) {
    let mut batch = kv.write_batch();
    for (key, value) in records {
        batch.put(key, value).unwrap();
    }
    batch.commit().await.unwrap();
}

/// Asserts that `batch` holds `writes`, in their order: it holds the bytes of
/// a batch of `kv` with these writes.
pub(super) fn assert_writes(
    kv: &Kv<SimFs>,
    batch: &WriteBatch<'_, SimFs>,
    writes: &[Write],
    context: &str,
) {
    let mut expected = kv.write_batch();
    for write in writes {
        match write {
            Write::Put(key) => expected.put(key, &[]).unwrap(),
            Write::Delete(key) => expected.delete(key).unwrap(),
        }
    }
    let summary =
        |batch: &WriteBatch<'_, SimFs>| (batch.count(), batch.size(), batch.checksum(Checksum(0)));
    assert_eq!(summary(batch), summary(&expected), "{context}: {writes:?}");
}

/// Runs `run` again and again on the store of shard 1, opened with empty
/// caches, with the n-th operation of the filesystem failing, from the first,
/// until a run doesn't reach it. A run either succeeds or fails with the
/// simulated failure. Returns how many failed.
pub(super) async fn count_read_failures(
    stores: &Stores,
    mut run: impl AsyncFnMut(&Kv<SimFs>) -> Result<(), DbError>,
) -> usize {
    let mut failures = 0;
    let mut n = 0;
    loop {
        n += 1;
        let kv = stores
            .cold_factory()
            .new_kv(NAMESPACE, 1, None)
            .await
            .unwrap();
        let ops = stores.fs.ops();
        stores.fs.fail_at(n);
        let result = run(&kv).await;
        stores.fs.stop_failing();
        let failed = stores.fs.ops() - ops >= n;
        if let Err(err) = result {
            assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
            failures += 1;
        }
        kv.close().await.unwrap();
        if !failed {
            return failures;
        }
    }
}

/// The key of the session `id`.
pub(super) fn session_of(id: i64) -> Vec<u8> {
    let mut key = b"__oxia/session/".to_vec();
    if id < 0 {
        key.extend_from_slice(format!("-{:015x}", id.unsigned_abs()).as_bytes());
    } else {
        key.extend_from_slice(format!("{id:016x}").as_bytes());
    }
    key
}

/// The shadow key of the ephemeral record at `key`, of the session `id`.
pub(super) fn shadow_of(id: i64, key: &[u8]) -> Vec<u8> {
    let mut shadow = session_of(id);
    shadow.push(b'/');
    path_escape(key, &mut shadow);
    shadow
}

/// The key of the entry that the index `name`, with the secondary key
/// `secondary_key`, gives the record at `key`.
pub(super) fn index_key_of(key: &[u8], name: &str, secondary_key: &str) -> Vec<u8> {
    let mut entry = format!("__oxia/idx/{name}/{secondary_key}\x01").into_bytes();
    path_escape(key, &mut entry);
    entry
}

/// The keys of the records of `db`, as text, sorted: the regular ones, and
/// those of the sessions and of the entries of the indexes.
pub(super) async fn keys(db: &Db<SimFs>) -> Vec<String> {
    let kept = |key: &[u8]| {
        !key.starts_with(b"__oxia/")
            || key.starts_with(b"__oxia/session/")
            || key.starts_with(b"__oxia/idx/")
    };
    let records = dump(db).await;
    let mut keys: Vec<String> = records
        .iter()
        .filter(|(key, _)| kept(key))
        .map(|(key, _)| text(key))
        .collect();
    keys.sort();
    keys
}
