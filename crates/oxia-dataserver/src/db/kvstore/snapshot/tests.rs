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

use std::io;
use std::path::{Path, PathBuf};

use oxia_common::compare::Encoder;
use roble::{Fs, WriteBuf};

use super::*;
use crate::db::kvstore::tests::{
    NAMESPACE, Op, new_kv, on_disk, put_keys, read_snapshot, simulate,
};
use crate::db::kvstore::{MAX_SNAPSHOT_CHUNK_SIZE, formats};

/// As Go's `TestPebbleSnapshotNewFailsWhenCheckpointDirectoryExists`.
#[test]
fn test_snapshot_new_fails_when_checkpoint_directory_exists() {
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        fs.create(Path::new("data/snapshots/shard-1/snapshot-1/a"))
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        let err = kv.snapshot().await.unwrap_err();
        assert!(matches!(err, DbError::SnapshotExists { .. }), "{err}");
        kv.close().await.unwrap();
    });
}

/// As Go's `TestPebbleSnapshotNewFailsWhenMarkerIsMissing`.
#[test]
fn test_snapshot_new_fails_when_marker_is_missing() {
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        fs.remove(
            &factory
                .database_dir(NAMESPACE, 1)
                .join(formats::MARKER_FILE_NAME),
        )
        .await
        .unwrap();
        let err = kv.snapshot().await.unwrap_err();
        assert!(
            matches!(&err, DbError::Store(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound),
            "{err}"
        );
        kv.close().await.unwrap();
    });
}

/// As Go's `TestPebbleSnapshotNewFailsOnFilesystemErrors` and
/// `TestPebbleSnapshotNewFailsWhenFlushFails`: each operation of the
/// filesystem that a snapshot runs, from the flush of the store to the list of
/// its files, fails it when it fails.
#[test]
fn test_snapshot_new_fails_on_filesystem_errors() {
    let ops = simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_keys(&kv, 10).await;
        let before = fs.ops();
        let snapshot = kv.snapshot().await.unwrap();
        let ops = fs.ops() - before;
        snapshot.close().await.unwrap();
        kv.close().await.unwrap();
        ops
    });
    // The flush leaves the files it made obsolete to its next sweep when it
    // fails to list or remove them: those two fail nothing
    let mut not_failed = Vec::new();
    for n in 1..=ops {
        simulate(async |factory, fs| {
            let kv = new_kv(&factory, Encoder::Natural).await;
            put_keys(&kv, 10).await;
            fs.fail_at(n);
            if let Ok(snapshot) = kv.snapshot().await {
                not_failed.push(n);
                fs.stop_failing();
                snapshot.close().await.unwrap();
            }
            fs.stop_failing();
            let _ = kv.close().await;
        });
    }
    assert_eq!(not_failed.len(), 2, "{not_failed:?} of {ops}");
}

/// As Go's `TestPebbleSnapshotCloseClosesPartiallyReadFile`: closing a
/// snapshot in the middle of a file removes the files of the snapshot.
#[test]
fn test_snapshot_close_closes_partially_read_file() {
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        let mut batch = kv.write_batch();
        let mut seed = 1u64;
        for key in [b"big-1", b"big-2", b"big-3", b"big-4", b"big-5", b"big-6"] {
            let value: Vec<u8> = (0..MAX_SNAPSHOT_CHUNK_SIZE / 4)
                .map(|_| {
                    seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                    (seed >> 56) as u8
                })
                .collect();
            batch.put(key, &value).unwrap();
        }
        batch.commit().await.unwrap();

        let mut snapshot = kv.snapshot().await.unwrap();
        loop {
            assert!(snapshot.valid(), "no file spans several chunks");
            if snapshot.chunk().await.unwrap().total_count() > 1 {
                break;
            }
            snapshot.next();
        }
        assert!(snapshot.file.is_some());
        let debug = format!("{snapshot:?}");
        assert!(debug.ends_with("reading: true }"), "{debug}");
        let path = snapshot.base_path().to_owned();
        snapshot.close().await.unwrap();
        assert!(fs.list(&path).await.unwrap().is_empty());
        kv.close().await.unwrap();
    });
}

/// As Go's `TestPebbleSnapshotChunkFailsWhenFileIsMissing`.
#[test]
fn test_snapshot_chunk_fails_when_file_is_missing() {
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        let mut snapshot = kv.snapshot().await.unwrap();
        assert!(snapshot.valid());
        let first = snapshot.base_path().join(&snapshot.files[0]);
        fs.remove(&first).await.unwrap();
        let err = snapshot.chunk().await.unwrap_err();
        assert!(
            matches!(&err, DbError::Store(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound),
            "{err}"
        );
        snapshot.close().await.unwrap();
        kv.close().await.unwrap();
    });
}

/// As Go's `TestPebbleSnapshotChunkFailsOnFilesystemErrors`, and
/// `TestPebbleSnapshotChunkFailsWhenFileCannotBeOpened`, whose open fails
/// here as the filesystem fails it: each operation of the read of a chunk
/// fails it when it fails.
#[test]
fn test_snapshot_chunk_fails_on_filesystem_errors() {
    let ops = simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        let mut snapshot = kv.snapshot().await.unwrap();
        let before = fs.ops();
        snapshot.chunk().await.unwrap();
        let ops = fs.ops() - before;
        snapshot.close().await.unwrap();
        kv.close().await.unwrap();
        ops
    });
    assert!(ops >= 2, "{ops}");
    for n in 1..=ops {
        simulate(async |factory, fs| {
            let kv = new_kv(&factory, Encoder::Natural).await;
            let mut snapshot = kv.snapshot().await.unwrap();
            fs.fail_at(n);
            snapshot.chunk().await.unwrap_err();
            fs.stop_failing();
            snapshot.close().await.unwrap();
            kv.close().await.unwrap();
        });
    }
}

/// The read of a chunk fails when the size of its file can't be read.
#[test]
fn test_snapshot_chunk_fails_when_the_size_of_the_file_fails() {
    on_disk("snapshot-len", async |factory, fs| {
        let kv = factory.new_kv(NAMESPACE, 1, Some(Encoder::Natural));
        let kv = kv.await.unwrap();
        let mut snapshot = kv.snapshot().await.unwrap();
        fs.fail_when(|op, _| op == Op::Len);
        let err = snapshot.chunk().await.unwrap_err();
        assert!(err.to_string().contains("injected (Len)"), "{err}");
        fs.heal();
        assert!(snapshot.file.is_none());
        snapshot.close().await.unwrap();
        kv.close().await.unwrap();
    });
}

/// As Go's `TestPebbleSnapshotChunkClosesFileOfChunkMultipleSize`: a file of
/// a multiple of the chunk size takes as many chunks, and an empty file one.
#[test]
fn test_snapshot_chunk_closes_file_of_chunk_multiple_size() {
    simulate(async |_, fs| {
        let path = PathBuf::from("snapshot");
        let sizes = [
            ("chunk-multiple", 2 * MAX_SNAPSHOT_CHUNK_SIZE as usize),
            ("empty", 0),
            ("small", 10),
        ];
        for (name, size) in sizes {
            let disk = fs.create(&path.join(name)).await.unwrap();
            let (written, _) = disk.write(WriteBuf::new(vec![7; size]), 0, ()).await;
            written.unwrap();
            disk.close().await.unwrap();
        }
        let mut snapshot = Snapshot {
            fs: fs.clone(),
            path,
            files: sizes.iter().map(|(name, _)| name.to_string()).collect(),
            chunk_count: 0,
            chunk_index: 0,
            file: None,
        };

        let chunks: Vec<_> = read_snapshot(&mut snapshot)
            .await
            .into_iter()
            .map(|chunk| {
                (
                    chunk.name().to_owned(),
                    chunk.index(),
                    chunk.total_count(),
                    chunk.content().len(),
                )
            })
            .collect();
        let max = MAX_SNAPSHOT_CHUNK_SIZE as usize;
        assert_eq!(
            chunks,
            [
                ("chunk-multiple".to_owned(), 0, 2, max),
                ("chunk-multiple".to_owned(), 1, 2, max),
                ("empty".to_owned(), 0, 1, 0),
                ("small".to_owned(), 0, 1, 10),
            ]
        );
        assert!(snapshot.file.is_none());
        snapshot.close().await.unwrap();
    });
}
