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

//! The reads of a store whose files fail: each operation of the filesystem
//! that a read runs, failed in turn, fails the read, which the store answers
//! again once the filesystem works.

use std::path::PathBuf;

use oxia_common::compare::Encoder;
use roble::sim::SimFs;

use super::super::*;
use super::fixtures::*;
use crate::db::DbError;
use crate::db::kvstore::Comparison::{Equal, Higher};

/// Keys on both sides of the internal ones, which the natural encoding sorts
/// between them, each with a value larger than the block cache: each read of a
/// key reads the disk.
const KEYS: [&[u8]; 7] = [
    b"A1",
    b"A2",
    b"__oxia/i1",
    b"__oxia/i2",
    b"a1",
    b"a2",
    b"a3",
];

/// Every read of the store, on keys that are on disk only.
async fn read_all(kv: &Kv<SimFs>) -> Result<Vec<Vec<u8>>, DbError> {
    let mut found = Vec::new();
    let mut buf = GetBuf::new();
    if kv.get(b"a2", Equal, NO_INTERNAL_KEYS, &mut buf).await? {
        found.push(buf.key().to_vec());
    }
    // From the regular keys, over the internal ones, to the next regular key
    if kv.get(b"A2", Higher, NO_INTERNAL_KEYS, &mut buf).await? {
        found.push(buf.key().to_vec());
    }
    let it = kv.seek(b"a1", Higher).await?;
    found.push(it.key().to_vec());

    let mut it = kv.range_scan(b"", b"", NO_INTERNAL_KEYS).await?;
    while it.is_valid() {
        found.push(it.key().to_vec());
        it.next().await?;
    }
    let mut it = kv
        .key_range_scan_reverse(b"", b"", NO_INTERNAL_KEYS)
        .await?;
    while it.is_valid() {
        found.push(it.key().to_vec());
        it.prev().await?;
    }
    let mut it = kv.range_scan(b"", b"", NO_INTERNAL_KEYS).await?;
    it.seek_ge(b"a1").await?;
    found.push(it.key().to_vec());
    it.seek_lt(b"a1").await?;
    found.push(it.key().to_vec());

    let mut it = kv.key_prefix_iterator(b"a", b"")?;
    it.seek_ge(b"a").await?;
    found.push(it.key().to_vec());
    it.next().await?;
    found.push(it.key().to_vec());
    it.prev().await?;
    found.push(it.key().to_vec());
    it.seek_lt(b"b").await?;
    found.push(it.key().to_vec());
    if let Some(value) = it.lookup(b"A1").await? {
        found.push(value.to_vec());
    }
    Ok(found)
}

#[test]
fn test_kv_reads_fail_with_the_filesystem() {
    let expected = simulate(async |factory, fs| {
        let (kv, _cold) = cold_store(&factory, &fs).await;
        let found = read_all(&kv).await.unwrap();
        kv.close().await.unwrap();
        found
    });
    let mut failures = 0;
    for n in 1.. {
        let (failed, errored) = simulate(async |factory, fs| {
            let (kv, _cold) = cold_store(&factory, &fs).await;
            let ops = fs.ops();
            fs.fail_at(n);
            let found = read_all(&kv).await;
            fs.stop_failing();
            let failed = fs.ops() - ops >= n;
            let errored = match found {
                Ok(found) => {
                    assert_eq!(found, expected, "{n}");
                    false
                }
                Err(error) => {
                    assert!(
                        error.to_string().contains("simulated failure"),
                        "{n}: {error}"
                    );
                    // The next reads find the keys
                    assert_eq!(read_all(&kv).await.unwrap(), expected, "{n}");
                    true
                }
            };
            kv.close().await.unwrap();
            (failed, errored)
        });
        failures += usize::from(errored);
        if !failed {
            break;
        }
    }
    assert!(failures > 0);
}

/// A store with [`KEYS`], reopened by another factory on the same files: its
/// keys are in its files, and neither its tables nor their blocks are in the
/// caches of that factory, which it returns too.
async fn cold_store(factory: &Factory<SimFs>, fs: &SimFs) -> (Kv<SimFs>, Factory<SimFs>) {
    let kv = new_kv(factory, Encoder::Natural).await;
    let runtime = kv.runtime().clone();
    let value = vec![b'v'; 2 << 20];
    let mut batch = kv.write_batch();
    for key in KEYS {
        batch.put(key, &value).unwrap();
    }
    batch.commit().await.unwrap();
    kv.close().await.unwrap();
    let options = FactoryOptions {
        data_dir: PathBuf::from("data"),
        cache_size_mb: 1,
        use_wal: false,
        sync_data: false,
    };
    let factory = Factory::new(StoreEnv::new(fs.clone(), runtime), options);
    (new_kv(&factory, Encoder::Natural).await, factory)
}
