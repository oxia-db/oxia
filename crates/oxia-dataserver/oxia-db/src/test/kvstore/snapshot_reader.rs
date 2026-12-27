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

use std::path::Path;

use roble::{Disk, Fs, WriteBuf};

use super::*;
use crate::kvstore::tests::{NAMESPACE, new_kv, put_keys, simulate};

/// As Go's `TestOpenSnapshotReaderFailsOnUnknownKeyEncoding`.
#[compio::test]
async fn test_open_snapshot_reader_fails_on_unknown_key_encoding() {
    simulate(async |factory, fs| {
        let path = Path::new("snapshot");
        let disk = fs
            .create(&path.join(formats::MARKER_FILE_NAME))
            .await
            .unwrap();
        let (written, _) = disk.write(WriteBuf::new(b"unknown".to_vec()), 0, ()).await;
        written.unwrap();
        disk.close().await.unwrap();

        let err = open_snapshot_reader(&factory.env, path).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("failed to read the key encoding of the snapshot"),
            "{err}"
        );
    })
    .await;
}

/// As Go's `TestOpenSnapshotReaderFailsWithoutDatabase`.
#[compio::test]
async fn test_open_snapshot_reader_fails_without_database() {
    simulate(async |factory, _| {
        let err = open_snapshot_reader(&factory.env, Path::new("snapshot"))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("failed to open the snapshot"),
            "{err}"
        );
    })
    .await;
}

/// The reader reads the values of the files, and none of the store's writes
/// after the snapshot.
#[compio::test]
async fn test_snapshot_reader_get() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_keys(&kv, 3).await;
        let snapshot = kv.snapshot().await.unwrap();
        let mut batch = kv.write_batch();
        batch.put(b"key-3", b"v").unwrap();
        batch.commit().await.unwrap();

        let reader = open_snapshot_reader(&factory.env, snapshot.base_path())
            .await
            .unwrap();
        let mut buf = GetBuf::new();
        assert!(
            reader
                .get(b"key-1", Comparison::Equal, &mut buf)
                .await
                .unwrap()
        );
        assert_eq!(buf.key(), b"key-1");
        assert_eq!(buf.value(), b"v-key-1");
        assert!(
            !reader
                .get(b"key-3", Comparison::Equal, &mut buf)
                .await
                .unwrap()
        );
        reader.close().await.unwrap();
        snapshot.close().await.unwrap();
        kv.close().await.unwrap();
    })
    .await;
}

/// As Go's `TestSnapshotReaderGetRejectsRangeReads`.
#[compio::test]
async fn test_snapshot_reader_get_rejects_range_reads() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        let snapshot = kv.snapshot().await.unwrap();
        let reader = open_snapshot_reader(&factory.env, snapshot.base_path())
            .await
            .unwrap();

        let err = reader
            .get(b"a", Comparison::Floor, &mut GetBuf::new())
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("only supports point reads"),
            "{err}"
        );
        reader.close().await.unwrap();
        snapshot.close().await.unwrap();
        kv.close().await.unwrap();
    })
    .await;
}

/// As Go's `TestSnapshotReaderGetReturnsReadError`.
#[compio::test]
async fn test_snapshot_reader_get_returns_read_error() {
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_keys(&kv, 3).await;
        let snapshot = kv.snapshot().await.unwrap();
        let reader = open_snapshot_reader(&factory.env, snapshot.base_path())
            .await
            .unwrap();
        let mut buf = GetBuf::new();

        fs.fail_at(1);
        let err = reader
            .get(b"key-1", Comparison::Equal, &mut buf)
            .await
            .unwrap_err();
        assert!(matches!(err, DbError::Store(_)), "{err}");
        fs.stop_failing();
        assert!(
            reader
                .get(b"key-1", Comparison::Equal, &mut buf)
                .await
                .unwrap()
        );
        reader.close().await.unwrap();
        snapshot.close().await.unwrap();
        kv.close().await.unwrap();
    })
    .await;
}

/// The files of `NAMESPACE` are those of the tests' stores.
#[compio::test]
async fn test_snapshot_reader_debug() {
    simulate(async |factory, _| {
        let kv = factory
            .new_kv(NAMESPACE, 1, Some(Encoder::Natural))
            .await
            .unwrap();
        let snapshot = kv.snapshot().await.unwrap();
        let reader = open_snapshot_reader(&factory.env, snapshot.base_path())
            .await
            .unwrap();
        assert!(format!("{reader:?}").contains("Natural"));
        reader.close().await.unwrap();
        snapshot.close().await.unwrap();
        kv.close().await.unwrap();
    })
    .await;
}
