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

use std::path::{Path, PathBuf};

use oxia_common::compare::Encoder;
use oxia_runtime::Runtime;
use roble::{Disk, FileFs, Fs, WriteBuf};

use super::super::*;
use super::fixtures::*;
use crate::db::DbError;
use crate::db::kvstore::Comparison::Equal;

/// A snapshot of a store replaces the store of another, as Go's
/// `TestPebbleSnapshot_Loader`, with the files of a closed store for the
/// checkpoint: test_kv_snapshot_installs_through_the_loader takes them with
/// a snapshot.
#[test]
fn test_snapshot_loader() {
    simulate(async |factory, fs| {
        let chunks = snapshot_files(&factory, &fs, 100).await;
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_all(&kv, &[b"my-key-2"]).await;
        kv.close().await.unwrap();

        let mut loader = factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap();
        for (name, content) in &chunks {
            loader.add_chunk(name, 0, 1, content).await.unwrap();
        }
        loader.complete().await.unwrap();
        let debug = format!("{loader:?}");
        assert!(
            debug.ends_with("writing: false, complete: true }"),
            "{debug}"
        );
        loader.close().await.unwrap();

        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Natural);
        assert_keys(&kv, 100).await;
        let mut buf = GetBuf::new();
        let found = kv
            .get(b"my-key-2", Equal, IteratorOpts::NO_INTERNAL_KEYS, &mut buf)
            .await
            .unwrap();
        assert!(!found);
        kv.close().await.unwrap();
    });
}

/// The installed store survives a crash, which loses what wasn't synced, as
/// Go's `TestPebbleSnapshotLoader_SurvivesMachineCrash`.
#[test]
fn test_snapshot_loader_survives_machine_crash() {
    for open_before_crash in [false, true] {
        simulate(async |factory, fs| {
            let chunks = snapshot_files(&factory, &fs, 100).await;
            new_kv(&factory, Encoder::Natural)
                .await
                .close()
                .await
                .unwrap();
            let mut loader = factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap();
            for (name, content) in &chunks {
                let half = content.len() / 2;
                loader
                    .add_chunk(name, 0, 2, &content[..half])
                    .await
                    .unwrap();
                loader
                    .add_chunk(name, 1, 2, &content[half..])
                    .await
                    .unwrap();
            }
            loader.complete().await.unwrap();
            loader.close().await.unwrap();
            if open_before_crash {
                let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
                kv.close().await.unwrap();
            }
            fs.crash();

            let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
            assert_eq!(kv.encoder(), Encoder::Natural);
            assert_keys(&kv, 100).await;
            kv.close().await.unwrap();
        });
    }
}

/// As Go's `TestPebbleSnapshotLoader_RejectsPathTraversal`.
#[test]
fn test_snapshot_loader_rejects_path_traversal() {
    simulate(async |factory, _| {
        let mut loader = factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap();
        for name in [
            "",
            ".",
            "..",
            "../escape",
            "sub/dir/file",
            "./MANIFEST-000001",
            "/abs",
            "a/",
        ] {
            let err = loader.add_chunk(name, 0, 1, b"payload").await.unwrap_err();
            assert!(
                matches!(err, DbError::InvalidSnapshotFile { .. }),
                "{name}: {err}"
            );
        }
        let err = loader.add_chunk("..", 0, 1, b"payload").await.unwrap_err();
        assert_eq!(err.to_string(), "invalid snapshot chunk file name: \"..\"");
        loader
            .add_chunk("oxia-key-encoding-format", 0, 1, b"payload")
            .await
            .unwrap();
        loader.close().await.unwrap();
    });
}

/// As Go's `TestPebbleFactoryNewSnapshotLoaderRejectsEmptyNamespace`.
#[test]
fn test_factory_new_snapshot_loader_rejects_empty_namespace() {
    simulate(async |factory, _| {
        let err = factory.new_snapshot_loader("", 1).await.unwrap_err();
        assert!(
            err.to_string().contains("namespace must not be empty"),
            "{err}"
        );
    });
}

/// As Go's `TestPebbleSnapshotLoaderAddChunkRejectsUnfinishedFile`, and a
/// chunk of no file, where Go would dereference a nil file.
#[test]
fn test_snapshot_loader_add_chunk_rejects_unfinished_file() {
    simulate(async |factory, _| {
        let mut loader = factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap();
        let err = loader.add_chunk("b", 1, 2, b"other").await.unwrap_err();
        assert_eq!(err.to_string(), "Inconsistent snapshot: chunk of no file");
        loader.add_chunk("a", 0, 2, b"first").await.unwrap();
        let err = loader.add_chunk("b", 0, 1, b"other").await.unwrap_err();
        assert!(
            err.to_string().contains("previous file not finished"),
            "{err}"
        );
        loader.close().await.unwrap();
    });
}

/// As Go's `TestPebbleSnapshotLoaderFailsOnFilesystemErrors`: each operation
/// of the filesystem that fails fails the step of the loader that runs it.
#[test]
fn test_snapshot_loader_fails_on_filesystem_errors() {
    // The list and the mkdir of the creation, the create, the write and the
    // sync of the chunk, the syncs of the two directories
    for n in 1..=7 {
        simulate(async |factory, fs| {
            fs.fail_at(n);
            let mut loader = match factory.new_snapshot_loader(NAMESPACE, 1).await {
                Ok(loader) => loader,
                Err(err) => {
                    assert!(n <= 2, "{n}: {err}");
                    return;
                }
            };
            let failed = match loader.add_chunk("a", 0, 1, b"content").await {
                Err(_) => true,
                Ok(()) => loader.complete().await.is_err(),
            };
            assert!(failed, "{n}");
            fs.stop_failing();
            loader.close().await.unwrap();
            assert!(
                fs.list(&factory.database_dir(NAMESPACE, 1))
                    .await
                    .unwrap()
                    .is_empty()
            );
        });
    }
    // The removal of a file of the store
    simulate(async |factory, fs| {
        new_kv(&factory, Encoder::Natural)
            .await
            .close()
            .await
            .unwrap();
        fs.fail_at(2);
        factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap_err();
    });
}

/// The removal of a store that doesn't exist on a real filesystem, whose list
/// fails, and the failure of a list.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_snapshot_loader_on_files() {
    let dir = std::env::temp_dir().join(format!("oxia-snapshot-loader-{}", std::process::id()));
    Runtime::block_on_compio(async |runtime| {
        let options = FactoryOptions {
            data_dir: dir.clone(),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        };
        let factory = Factory::new(StoreEnv::new(FileFs, runtime), options);
        let mut loader = factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap();
        loader.add_chunk("a", 0, 2, b"first").await.unwrap();
        loader.close().await.unwrap();
        std::fs::write(dir.join(NAMESPACE).join("shard-2"), b"a file").unwrap();
        factory.new_snapshot_loader(NAMESPACE, 2).await.unwrap_err();
    })
    .unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// As Go's `TestPebbleSnapshot`: the chunks of a snapshot, written into the
/// directory of another store, make a store that holds the keys, and closing
/// the snapshot removes its files.
#[test]
fn test_kv_snapshot() {
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_keys(&kv, 100).await;
        let mut snapshot = kv.snapshot().await.unwrap();
        assert_eq!(
            snapshot.base_path(),
            Path::new("data/snapshots/shard-1/snapshot-1")
        );

        let copy = Factory::new(
            StoreEnv::new(fs.clone(), factory.env.runtime.clone()),
            FactoryOptions {
                data_dir: PathBuf::from("copy"),
                ..factory.options.clone()
            },
        );
        let copy_dir = copy.database_dir(NAMESPACE, 1);
        let mut offsets = std::collections::HashMap::new();
        for chunk in read_snapshot(&mut snapshot).await {
            let path = copy_dir.join(chunk.name());
            let disk = match offsets.get(chunk.name()) {
                None => fs.create(&path).await.unwrap(),
                Some(_) => fs.open(&path, roble::Access::ReadWrite).await.unwrap(),
            };
            let offset = offsets.entry(chunk.name().to_owned()).or_insert(0u64);
            let (written, _) = disk
                .write(WriteBuf::new(chunk.content().to_vec()), *offset, ())
                .await;
            written.unwrap();
            *offset += chunk.content().len() as u64;
            disk.close().await.unwrap();
        }
        let path = snapshot.base_path().to_owned();
        assert!(!fs.list(&path).await.unwrap().is_empty());
        snapshot.close().await.unwrap();
        assert!(fs.list(&path).await.unwrap().is_empty());
        kv.close().await.unwrap();

        let kv = copy.new_kv(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Natural);
        assert_keys(&kv, 100).await;
        kv.close().await.unwrap();
    });
}

/// A snapshot, installed by a loader, replaces the store of another shard, as
/// the snapshot of a leader replaces the store of a follower: the part of
/// Go's `TestPebbleSnapshot_Loader` that takes the snapshot of a store.
#[test]
fn test_kv_snapshot_installs_through_the_loader() {
    simulate(async |factory, _| {
        let kv = factory
            .new_kv(NAMESPACE, 2, Some(Encoder::Hierarchical))
            .await
            .unwrap();
        put_keys(&kv, 100).await;
        let mut snapshot = kv.snapshot().await.unwrap();
        let mut loader = factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap();
        for chunk in read_snapshot(&mut snapshot).await {
            loader
                .add_chunk(
                    chunk.name(),
                    chunk.index(),
                    chunk.total_count(),
                    chunk.content(),
                )
                .await
                .unwrap();
        }
        loader.complete().await.unwrap();
        loader.close().await.unwrap();
        snapshot.close().await.unwrap();
        kv.close().await.unwrap();

        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Hierarchical);
        assert_keys(&kv, 100).await;
        kv.close().await.unwrap();
    });
}

/// As Go's `TestPebbleSnapshotPathsStayUniqueAcrossReopen`.
#[test]
fn test_kv_snapshot_paths_stay_unique_across_reopen() {
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        let held = kv.snapshot().await.unwrap();
        kv.close().await.unwrap();

        let kv = new_kv(&factory, Encoder::Natural).await;
        let next = kv.snapshot().await.unwrap();
        assert_ne!(held.base_path(), next.base_path());
        assert!(!fs.list(held.base_path()).await.unwrap().is_empty());

        next.close().await.unwrap();
        held.close().await.unwrap();
        kv.close().await.unwrap();
    });
}
