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

//! The tests of what a member holds of a shard, and the storages that the tests of its parts
//! open.

use std::path::{Path, PathBuf};

use oxia_async::CancellationToken;
use oxia_db::kvstore::{self, StoreEnv};
use oxia_rt::Runtime;
use roble::sim::SimFs;

use super::*;
use crate::replica::storage::tests::{
    NAMESPACE, SEGMENT_SIZE, append_all, copy_go_wal, entry, log_buffer, log_options_with, run,
    shard_dir,
};
use crate::rpc::tests::FakeReplicationRpc;
use crate::{DirectorConfig, LogOptions};

/// What a member of `shard` holds in term 1: a log in `log_options`, and a new database on `fs`.
/// It calls the other members through `rpc`.
pub(crate) async fn open_storage(
    runtime: Runtime,
    fs: SimFs,
    log_options: LogOptions,
    rpc: Rc<FakeReplicationRpc>,
    shard: i64,
) -> Storage<SimFs, FakeReplicationRpc> {
    let kv_factory = kvstore::Factory::new(
        StoreEnv::new(fs, runtime.clone()),
        kvstore::FactoryOptions {
            data_dir: "data".into(),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        },
    );
    let config = DirectorConfig {
        runtime,
        kv_factory: Rc::new(kv_factory),
        log_options,
        log_buffer: log_buffer(),
        rpc,
        checksum_interval: None,
    };
    let env = ShardEnv::new(NAMESPACE, shard, Rc::new(config), CancellationToken::new());
    let opened = Storage::open(Rc::new(env), Some(Encoder::Hierarchical)).await;
    let mut storage = opened.unwrap();
    storage.term = 1;
    storage
}

/// What a member of `shard` holds, with its log in `dir`.
pub(crate) async fn open_in(
    runtime: Runtime,
    dir: &Path,
    shard: i64,
) -> Storage<SimFs, FakeReplicationRpc> {
    let options = log_options_with(dir, SEGMENT_SIZE);
    open_storage(runtime, SimFs::new(), options, Rc::default(), shard).await
}

pub(crate) fn entry_id(term: i64, offset: i64) -> EntryId {
    EntryId {
        term,
        offset,
        ..EntryId::default()
    }
}

#[test]
fn test_storage_offsets_of_an_empty_log() {
    run("empty", async |runtime: Runtime, dir: PathBuf| {
        let storage = open_in(runtime, &dir, 0).await;
        storage.log.reset(42, 0).await.unwrap();
        assert_eq!(storage.first_offset(), INVALID_OFFSET);
        assert_eq!(storage.last_offset(), INVALID_OFFSET);
        assert_eq!(storage.next_offset(), 42);
        let last = storage.last_entry_id().await.unwrap();
        assert_eq!(last, entry_id(INVALID_TERM, INVALID_OFFSET));
        storage.close().await.unwrap();
    });
}

/// The offsets and the terms of the entries are those of the log, also of one that Go wrote.
#[test]
fn test_storage_offsets_of_a_go_wal() {
    run("go-offsets", async |runtime: Runtime, dir: PathBuf| {
        for (shard, entries) in [(0, 20), (1, 12)] {
            copy_go_wal(shard, &shard_dir(&dir, shard));
            let storage = open_in(runtime.clone(), &dir, shard).await;
            assert_eq!(storage.first_offset(), 0, "shard {shard}");
            assert_eq!(storage.last_offset(), entries - 1, "shard {shard}");
            assert_eq!(storage.next_offset(), entries, "shard {shard}");
            assert_eq!(storage.entry_id(9).await.unwrap(), entry_id(1, 9));
            assert_eq!(
                storage.last_entry_id().await.unwrap(),
                entry_id(2, entries - 1)
            );
            storage.close().await.unwrap();
        }
    });
}

/// The log refuses an entry at another offset than its own: one before it failed,
/// or is missing. It takes no offset, and the next one is as it was.
#[test]
fn test_storage_append_refuses_another_offset_than_the_next() {
    run("out-of-order", async |runtime: Runtime, dir: PathBuf| {
        let storage = open_in(runtime, &dir, 0).await;
        let appended = storage.append(&entry(1, 1, 10), &mut Vec::new());
        let error = appended.await.unwrap_err();
        let expected = fanwal::Error::OutOfOrder {
            offset: 1,
            expected: 0,
        };
        assert_eq!(error.to_string(), expected.to_string());
        append_all(&storage.log, [entry(1, 0, 10)]).await;
        assert_eq!(storage.last_offset(), 0);
        storage.close().await.unwrap();
    });
}

/// An entry that isn't a `LogEntry` has no term.
#[test]
fn test_storage_entry_id_fails_on_an_undecodable_entry() {
    run("undecodable", async |runtime: Runtime, dir: PathBuf| {
        let storage = open_in(runtime, &dir, 0).await;
        storage.log.append(0, &[0xff]).await.unwrap();
        let error = storage.last_entry_id().await.unwrap_err();
        assert!(
            matches!(error, ShardError::InvalidEntry { offset: 0, .. }),
            "{error}"
        );
        storage.close().await.unwrap();
    });
}

/// The files of a log go with it, also those of one that can't delete itself any more.
#[test]
fn test_delete_log_removes_its_files() {
    run("delete", async |runtime: Runtime, dir: PathBuf| {
        for (shard, closed) in [(0, false), (1, true)] {
            let storage = open_in(runtime.clone(), &dir, shard).await;
            append_all(&storage.log, (0..3).map(|o| entry(1, o, 10))).await;
            if closed {
                storage.log.clone().close().await.unwrap();
            }
            assert!(shard_dir(&dir, shard).exists());
            let deleted = delete_log(&storage.env, storage.log.clone()).await;
            deleted.unwrap();
            assert!(!shard_dir(&dir, shard).exists(), "closed: {closed}");
        }
    });
}
