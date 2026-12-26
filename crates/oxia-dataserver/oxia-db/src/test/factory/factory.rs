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

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::task::Poll;

use opentelemetry::KeyValue;
use opentelemetry_sdk::metrics::{ManualReader, SdkMeterProvider};
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use roble::sim::SimFs;

use super::*;
use crate::kvstore::Comparison::{Ceiling, Equal, Floor, Higher, Lower};
use crate::kvstore::tests::{
    DirFs, NAMESPACE, NO_INTERNAL_KEYS, Reader, SHOW_INTERNAL_KEYS, collected, finish_install,
    found, get, new_kv, put_all, read_snapshot, simulate, simulate_on,
};
use crate::kvstore::{GetBuf, KeyIter};
use crate::tests::poll_now;

/// The fields that are not set take their defaults, which put the stores in
/// `data`. From `TestNewPebbleKVFactoryUsesDefaultOptions`, without the removal
/// of the snapshots, which the shard asks for before it opens its database.
#[compio::test]
async fn test_factory_uses_default_options() {
    simulate(async |_, fs| {
        let config = FactoryConfig {
            data_dir: PathBuf::new(),
            cache_size_mb: 0,
            ..FactoryConfig::default()
        };
        let factory = Factory::new(fs.clone(), config);
        assert_eq!(factory.config.cache_size_mb, 100);
        // The log of the shard holds the writes
        assert_eq!(factory.wal, Wal::Off);
        let dir = factory.dir(NAMESPACE, 1);
        assert_eq!(dir, Path::new("data/default/shard-1"));

        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        put_all(&kv, &[b"a"]).await;
        kv.close().await.unwrap();
        let marker = fs.durable(&dir.join("oxia-key-encoding-format"));
        assert_eq!(marker.as_deref(), Some(b"hierarchical".as_slice()));
    })
    .await;
}

/// A factory given a meter provider exports roble's metrics through it: those
/// of a store, with the labels that Go gives the metrics of a shard, and those
/// of the cache. The histograms reach the reader through nanometer's
/// `Producer`. Once warm, a get and the moves of an iterator still allocate
/// nothing as they record (D39). Not in the Go tests, whose metrics of a store
/// are Oxia's own (`TestPebbleReadWriteOpsMetrics`).
///
/// The only test with a provider: nanometer exports a metric through the first
/// provider in the process that it was created with, and the reader of a
/// second provider would find none.
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn test_factory_meter_provider_exports_roble_metrics() {
    let reader = Reader(Arc::new(
        ManualReader::builder()
            .with_producer(nanometer::Producer::new())
            .build(),
    ));
    let provider = SdkMeterProvider::builder()
        .with_reader(reader.clone())
        .build();
    simulate(async |factory, fs| {
        assert!(format!("{factory:?}").contains("metered: false"));
        let config = FactoryConfig {
            meter_provider: Some(Arc::new(provider)),
            ..factory.config.clone()
        };
        let factory = Factory::new(fs, config);
        assert!(format!("{factory:?}").contains("metered: true"));
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(&kv, &[b"a", b"b", b"c"]).await;
        kv.flush().await.unwrap();

        let shard = [
            KeyValue::new("oxia_namespace", NAMESPACE),
            KeyValue::new("shard", 1_i64),
        ];
        let puts = [&shard[..], &[KeyValue::new("roble.operation.type", "put")]].concat();
        assert_eq!(collected(&reader, "roble.write.operations", &puts), 3);
        // The histograms, from nanometer's producer: the time the batch took to
        // write, and its number of entries
        assert_eq!(collected(&reader, "roble.write.duration", &shard), 1);
        assert_eq!(collected(&reader, "roble.write.entries", &shard), 1);
        let blocks = [KeyValue::new("roble.cache", "block")];
        assert_eq!(collected(&reader, "roble.cache.limit", &blocks), 1 << 20);

        // Warm: the blocks in the cache, and the buffers of the iterator grown,
        // which takes it two rounds, as in test_key_iter_allocations
        let moves = async |it: &mut KeyIter<SimFs>| {
            it.next().await?;
            it.prev().await
        };
        let comparisons = [Equal, Floor, Ceiling, Lower, Higher];
        let mut buf = GetBuf::new();
        let mut it = kv.range_scan(b"", b"", NO_INTERNAL_KEYS).await.unwrap();
        for _ in 0..2 {
            for comparison in comparisons {
                kv.get(b"b", comparison, NO_INTERNAL_KEYS, &mut buf)
                    .await
                    .unwrap();
            }
            moves(&mut it).await.unwrap();
        }
        for comparison in comparisons {
            let (n, poll) =
                allocated_bytes(|| poll_now(kv.get(b"b", comparison, NO_INTERNAL_KEYS, &mut buf)));
            assert!(matches!(poll, Poll::Ready(Ok(true))), "{comparison:?}");
            assert_eq!(n, 0, "the bytes that a get allocates {comparison:?}");
        }
        let (n, poll) = allocated_bytes(|| poll_now(moves(&mut it)));
        assert!(matches!(poll, Poll::Ready(Ok(true))));
        assert_eq!(n, 0, "the bytes that the moves of an iterator allocate");
        drop(it);
        kv.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_factory_new_kv_rejects_empty_namespace() {
    simulate(async |factory, fs| {
        let err = factory
            .new_kv("", 1, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "namespace must not be empty");
        // Before anything was created
        assert_eq!(fs.ops(), 0);
    })
    .await;
}

#[compio::test]
async fn test_factory_rejects_invalid_namespace() {
    simulate(async |factory, fs| {
        let err = factory
            .new_kv("../escaped-ns", 7, Some(Encoder::Hierarchical))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("invalid path traversal sequence"),
            "{err}"
        );
        let err = factory.load_snapshot("../escaped-ns", 7).await.unwrap_err();
        assert!(
            err.to_string().contains("invalid path traversal sequence"),
            "{err}"
        );
        assert_eq!(fs.ops(), 0);
    })
    .await;
}

/// The directory of the store can't be created. Go puts a file in its way,
/// which the simulated filesystem doesn't check: its creation fails instead.
#[compio::test]
async fn test_factory_new_kv_fails_when_marker_cannot_be_created() {
    simulate(async |factory, fs| {
        // After the backup, the mark of an install, the marker and the files of
        // the directory were looked for
        fs.fail_at(5);
        let err = factory
            .new_kv(NAMESPACE, 1, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("(Mkdir)"), "{err}");
    })
    .await;
}

/// Opening a store fails, or opens it, when one of the operations of the
/// filesystem fails, whichever it is: roble lets the removal of the files that
/// the store no longer needs fail. A store that holds a key opens once the
/// filesystem works again, with its key. Not in the Go tests.
#[compio::test]
async fn test_factory_new_kv_fails_on_filesystem_errors() {
    simulate(async |factory, fs| {
        // A new store, in a directory of its own for each operation
        let mut failures = 0;
        for n in 1.. {
            let ops = fs.ops();
            fs.fail_at(n);
            let opened = factory
                .new_kv(NAMESPACE, n as i64, Some(Encoder::Natural))
                .await;
            fs.stop_failing();
            let failed = fs.ops() - ops >= n;
            match opened {
                Ok(kv) => kv.close().await.unwrap(),
                Err(err) => {
                    assert!(failed, "{err}");
                    failures += 1;
                }
            }
            if !failed {
                break;
            }
        }
        assert!(failures > 0);

        let kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap();
        put_all(&kv, &[b"a"]).await;
        kv.close().await.unwrap();
        for n in 1.. {
            let ops = fs.ops();
            fs.fail_at(n);
            let opened = factory.new_kv(NAMESPACE, 0, None).await;
            fs.stop_failing();
            let failed = fs.ops() - ops >= n;
            match opened {
                Ok(kv) => kv.close().await.unwrap(),
                Err(err) => assert!(failed, "{err}"),
            }
            let kv = factory.new_kv(NAMESPACE, 0, None).await.unwrap();
            assert_eq!(
                get(&kv, b"a", Equal).await,
                found("a", "v-a"),
                "operation {n}"
            );
            kv.close().await.unwrap();
            if !failed {
                break;
            }
        }
    })
    .await;
}

/// The memtables of the stores take nothing from the block cache: what a store
/// reads back fills it, however much the memtables of the others hold. Pebble
/// takes the room of its memtables from its cache, which Go's factory adds to
/// the cache.
#[compio::test]
async fn test_factory_mem_tables_leave_the_block_cache() {
    simulate(async |factory, _| {
        let cache_size = factory.config.cache_size_mb << 20;
        // The memtables of the two stores hold four times the size of the cache
        let value = vec![b'v'; 1024];
        let mut kvs = Vec::new();
        for shard in 0..2 {
            let kv = factory
                .new_kv(NAMESPACE, shard, Some(Encoder::Hierarchical))
                .await
                .unwrap();
            for i in 0..2 * cache_size / (100 * value.len()) {
                let mut batch = kv.write_batch();
                for j in 0..100 {
                    batch
                        .put(format!("key-{i:04}-{j:03}").as_bytes(), &value)
                        .unwrap();
                }
                batch.commit().await.unwrap();
            }
            kvs.push(kv);
        }
        assert_eq!(factory.caches.block_bytes_held(), 0);

        // Reading back what a store flushed fills the cache with its blocks
        kvs[0].flush().await.unwrap();
        let mut it = kvs[0]
            .range_scan(b"", b"", SHOW_INTERNAL_KEYS)
            .await
            .unwrap();
        while it.is_valid() {
            it.next().await.unwrap();
        }
        drop(it);
        assert!(factory.caches.block_bytes_held() > cache_size / 2);
        for kv in kvs {
            kv.close().await.unwrap();
        }
    })
    .await;
}

/// As Go's `TestPebbleDatabaseGenerationCountsReplacementsAndDeletions`, but that a snapshot
/// replaces the database as it takes its place: until then, it loads beside the database, which can
/// be open.
#[compio::test]
async fn test_database_generation_counts_replacements_and_deletions() {
    simulate_on(DirFs::default(), async |factory, _| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        assert_eq!(factory.generation(NAMESPACE, 1), 0);
        put_all(&kv, &[b"a"]).await;
        let mut snapshot = kv.snapshot().await.unwrap();
        let mut loader = factory.load_snapshot(NAMESPACE, 1).await.unwrap();
        for chunk in read_snapshot(&mut snapshot).await {
            let (name, index, count) = (chunk.name(), chunk.index(), chunk.total_count());
            let added = loader.add_chunk(name, index, count, chunk.content());
            added.await.unwrap();
        }
        snapshot.close().await.unwrap();
        kv.close().await.unwrap();
        assert_eq!(factory.generation(NAMESPACE, 1), 0, "it is still there");

        loader.complete().await.unwrap();
        assert_eq!(factory.generation(NAMESPACE, 1), 1);
        assert_eq!(
            factory.generation(NAMESPACE, 2),
            0,
            "other shards are not affected"
        );
        loader.close().await.unwrap();

        assert!(finish_install(&factory).await);
        let kv = new_kv(&factory, Encoder::Natural).await;
        assert_eq!(
            factory.generation(NAMESPACE, 1),
            1,
            "reopening keeps the database"
        );
        kv.delete().await.unwrap();
        assert_eq!(factory.generation(NAMESPACE, 1), 2);
    })
    .await;
}

/// As Go's `TestPebbleCleanupSnapshots` and the part of
/// `TestNewPebbleKVFactoryUsesDefaultOptions` that removes the snapshots: the
/// snapshots that a previous run left of the shard are removed, those of
/// another shard stay, and there are none to remove the second time.
#[compio::test]
async fn test_cleanup_snapshots() {
    let dir = std::env::temp_dir().join(format!("oxia-cleanup-snapshots-{}", std::process::id()));
    let snapshots = dir.join("snapshots");
    std::fs::create_dir_all(snapshots.join("shard-1").join("snapshot-1")).unwrap();
    std::fs::write(snapshots.join("shard-1").join("snapshot-1").join("a"), b"a").unwrap();
    std::fs::create_dir_all(snapshots.join("shard-2")).unwrap();
    std::fs::write(snapshots.join("shard-2").join("b"), b"b").unwrap();

    let cleanup = || remove_snapshots(&dir);
    cleanup().await.unwrap();
    assert!(
        !snapshots
            .join("shard-1")
            .join("snapshot-1")
            .join("a")
            .exists()
    );
    assert!(snapshots.join("shard-2").join("b").exists());
    cleanup().await.unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// As Go's `TestNewPebbleKVFactoryFailsWhenSnapshotsCannotBeRemoved`.
#[compio::test]
async fn test_cleanup_snapshots_fails_when_snapshots_cannot_be_removed() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "oxia-cleanup-snapshots-denied-{}",
        std::process::id()
    ));
    let shard = dir.join("snapshots").join("shard-1");
    std::fs::create_dir_all(&shard).unwrap();
    std::fs::write(shard.join("file"), b"").unwrap();
    std::fs::set_permissions(&shard, std::fs::Permissions::from_mode(0o500)).unwrap();

    let removed = remove_snapshots(&dir).await;
    std::fs::set_permissions(&shard, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    if rustix::process::geteuid().is_root() {
        return;
    }
    let Err(DbError::Store(roble::Error::Io(error))) = removed else {
        panic!("{removed:?}");
    };
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
}

/// Removes the snapshots of shard 1, as the shard does before it opens its
/// database in `dir`.
async fn remove_snapshots(dir: &Path) -> Result<(), DbError> {
    let config = FactoryConfig {
        data_dir: dir.to_owned(),
        ..FactoryConfig::default()
    };
    Factory::new(FileFs, config).remove_snapshots(1).await
}
