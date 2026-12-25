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

//! The stores of the tests of the leader's sessions and secondary indexes.

use oxia_checksum::Checksum;
use oxia_key::compare::Encoder;
use roble::sim::SimFs;

use oxia_db::kvstore::{Kv, WriteBatch};
use oxia_db::tests::{NAMESPACE, Stores, dump, text};
use oxia_db::{Db, DbError};

/// A write that a callback adds to a batch.
#[derive(Debug)]
pub(in crate::shard::lead) enum Write {
    /// The put of an empty value at the key, as of a shadow key or of the
    /// entry of an index.
    Put(Vec<u8>),
    /// The deletion of the key.
    Delete(Vec<u8>),
}

/// Opens the store of `shard`, with `encoder`.
pub(in crate::shard::lead) async fn new_kv(
    stores: &Stores,
    shard: i64,
    encoder: Encoder,
) -> Kv<SimFs> {
    let factory = &stores.factory;
    factory
        .new_kv(NAMESPACE, shard, Some(encoder))
        .await
        .unwrap()
}

/// Puts `records`, keys and values, in `kv`.
pub(in crate::shard::lead) async fn put_records(kv: &Kv<SimFs>, records: &[(&[u8], &[u8])]) {
    let mut batch = kv.write_batch();
    for (key, value) in records {
        batch.put(key, value).unwrap();
    }
    batch.commit().await.unwrap();
}

/// Asserts that `batch` holds `writes`, in their order: it holds the bytes of
/// a batch of `kv` with these writes.
pub(in crate::shard::lead) fn assert_writes(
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
pub(in crate::shard::lead) async fn count_read_failures(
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

/// The keys of the records of `db`, as text, sorted: the regular ones, and
/// those of the sessions and of the entries of the indexes.
pub(in crate::shard::lead) async fn keys(db: &Db<SimFs>) -> Vec<String> {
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
