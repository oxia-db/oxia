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
use std::sync::Arc;
use std::task::Poll;

use opentelemetry::KeyValue;
use opentelemetry_sdk::metrics::{ManualReader, SdkMeterProvider};
use oxia_key::compare::Encoder;
use oxia_rt::Runtime;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use roble::sim::SimFs;
use roble::{FileFs, Wal};

use super::super::*;
use super::fixtures::*;
use crate::kvstore::Comparison::{Ceiling, Equal, Floor, Higher, Lower};
use crate::tests::poll_now;

#[test]
fn test_factory_options_ensure_defaults_fills_missing_fields() {
    let mut options = FactoryOptions {
        data_dir: PathBuf::new(),
        cache_size_mb: 0,
        use_wal: false,
        sync_data: false,
    };
    options.ensure_defaults();
    assert_eq!(options.data_dir, Path::new("data"));
    assert_eq!(options.cache_size_mb, 100);
}

#[test]
fn test_factory_options_ensure_defaults_keeps_set_fields() {
    let mut options = FactoryOptions {
        data_dir: PathBuf::from("/my/data"),
        cache_size_mb: 7,
        use_wal: false,
        sync_data: false,
    };
    let set = options.clone();
    options.ensure_defaults();
    assert_eq!(options, set);
}

/// A store keeps a log of its writes with `use_wal`, which a commit syncs with
/// `sync_data`. Not in the Go tests.
#[test]
fn test_factory_options_wal() {
    for (use_wal, sync_data, wal) in [
        (false, false, Wal::Off),
        (false, true, Wal::Off),
        (true, false, Wal::Buffered),
        (true, true, Wal::Synced),
    ] {
        let options = FactoryOptions {
            use_wal,
            sync_data,
            ..FactoryOptions::default()
        };
        assert_eq!(
            options.wal(),
            wal,
            "use_wal {use_wal}, sync_data {sync_data}"
        );
    }
}

/// The options that are not set take their defaults, which put the stores in
/// `data`. From `TestNewPebbleKVFactoryUsesDefaultOptions`, without the removal
/// of the snapshots, which are not ported yet.
#[test]
fn test_factory_uses_default_options() {
    simulate(async |factory, fs| {
        let options = FactoryOptions {
            data_dir: PathBuf::new(),
            cache_size_mb: 0,
            use_wal: true,
            sync_data: true,
        };
        let factory = Factory::new(factory.env.clone(), options);
        assert_eq!(factory.options, FactoryOptions::default());
        let dir = factory.database_dir(NAMESPACE, 1);
        assert_eq!(dir, Path::new("data/default/shard-1"));

        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        put_all(&kv, &[b"a"]).await;
        kv.close().await.unwrap();
        let marker = fs.durable(&dir.join("oxia-key-encoding-format"));
        assert_eq!(marker.as_deref(), Some(b"hierarchical".as_slice()));
    });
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
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_factory_meter_provider_exports_roble_metrics() {
    let reader = Reader(Arc::new(
        ManualReader::builder()
            .with_producer(nanometer::Producer::new())
            .build(),
    ));
    let provider = SdkMeterProvider::builder()
        .with_reader(reader.clone())
        .build();
    simulate(async |factory, _| {
        assert!(format!("{factory:?}").contains("metered: false"));
        let factory = factory.meter_provider(Arc::new(provider));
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
            it.seek_ge(b"a").await?;
            it.next().await?;
            it.prev().await?;
            it.seek_lt(b"c").await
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
    });
}

#[test]
fn test_factory_new_kv_rejects_empty_namespace() {
    simulate(async |factory, fs| {
        let err = factory
            .new_kv("", 1, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "namespace must not be empty");
        // Before anything was created
        assert_eq!(fs.ops(), 0);
    });
}

#[test]
fn test_factory_rejects_invalid_namespace() {
    simulate(async |factory, fs| {
        let err = factory
            .new_kv("../escaped-ns", 7, Some(Encoder::Hierarchical))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("invalid path traversal sequence"),
            "{err}"
        );
        let err = factory
            .new_snapshot_loader("../escaped-ns", 7)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("invalid path traversal sequence"),
            "{err}"
        );
        assert_eq!(fs.ops(), 0);
    });
}

/// The directory of the store can't be created. Go puts a file in its way,
/// which the simulated filesystem doesn't check: its creation fails instead.
#[test]
fn test_factory_new_kv_fails_when_marker_cannot_be_created() {
    simulate(async |factory, fs| {
        // After the backup, the marker and the files of the directory were
        // looked for
        fs.fail_at(4);
        let err = factory
            .new_kv(NAMESPACE, 1, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("(Mkdir)"), "{err}");
    });
}

/// Opening a store fails, or opens it, when one of the operations of the
/// filesystem fails, whichever it is: roble lets the removal of the files that
/// the store no longer needs fail. A store that holds a key opens once the
/// filesystem works again, with its key. Not in the Go tests.
#[test]
fn test_factory_new_kv_fails_on_filesystem_errors() {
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
    });
}

/// The memtables of the stores take nothing from the block cache: what a store
/// reads back fills it, however much the memtables of the others hold. Pebble
/// takes the room of its memtables from its cache, which Go's factory adds to
/// the cache.
#[test]
fn test_factory_mem_tables_leave_the_block_cache() {
    simulate(async |factory, _| {
        let cache_size = factory.options.cache_size_mb << 20;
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
    });
}

/// As Go's `TestPebbleDatabaseGenerationCountsReplacementsAndDeletions`.
#[test]
fn test_database_generation_counts_replacements_and_deletions() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        assert_eq!(factory.database_generation(NAMESPACE, 1), 0);
        kv.close().await.unwrap();

        let loader = factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap();
        assert_eq!(
            factory.database_generation(NAMESPACE, 1),
            1,
            "a snapshot loader replaces the database from its creation"
        );
        assert_eq!(
            factory.database_generation(NAMESPACE, 2),
            0,
            "other shards are not affected"
        );
        loader.close().await.unwrap();

        let kv = new_kv(&factory, Encoder::Natural).await;
        assert_eq!(
            factory.database_generation(NAMESPACE, 1),
            1,
            "reopening keeps the database"
        );
        kv.delete().await.unwrap();
        assert_eq!(factory.database_generation(NAMESPACE, 1), 2);
    });
}

/// As Go's `TestPebbleCleanupSnapshots` and the part of
/// `TestNewPebbleKVFactoryUsesDefaultOptions` that removes the snapshots: the
/// snapshots that a previous run left of the shard are removed, those of
/// another shard stay, and there are none to remove the second time.
#[test]
fn test_cleanup_snapshots() {
    let dir = std::env::temp_dir().join(format!("oxia-cleanup-snapshots-{}", std::process::id()));
    let snapshots = dir.join("snapshots");
    std::fs::create_dir_all(snapshots.join("shard-1").join("snapshot-1")).unwrap();
    std::fs::write(snapshots.join("shard-1").join("snapshot-1").join("a"), b"a").unwrap();
    std::fs::create_dir_all(snapshots.join("shard-2")).unwrap();
    std::fs::write(snapshots.join("shard-2").join("b"), b"b").unwrap();

    let cleanup = || Runtime::block_on_compio(|runtime| cleanup_snapshots(runtime, &dir)).unwrap();
    cleanup().unwrap();
    assert!(
        !snapshots
            .join("shard-1")
            .join("snapshot-1")
            .join("a")
            .exists()
    );
    assert!(snapshots.join("shard-2").join("b").exists());
    cleanup().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// As Go's `TestNewPebbleKVFactoryFailsWhenSnapshotsCannotBeRemoved`.
#[test]
fn test_cleanup_snapshots_fails_when_snapshots_cannot_be_removed() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "oxia-cleanup-snapshots-denied-{}",
        std::process::id()
    ));
    let shard = dir.join("snapshots").join("shard-1");
    std::fs::create_dir_all(&shard).unwrap();
    std::fs::write(shard.join("file"), b"").unwrap();
    std::fs::set_permissions(&shard, std::fs::Permissions::from_mode(0o500)).unwrap();

    let removed = Runtime::block_on_compio(|runtime| cleanup_snapshots(runtime, &dir)).unwrap();
    std::fs::set_permissions(&shard, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    if rustix::process::geteuid().is_root() {
        return;
    }
    let Err(roble::Error::Io(error)) = removed else {
        panic!("{removed:?}");
    };
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
}

/// Removes the snapshots of shard 1, as the shard does before it opens its
/// store in `dir`.
async fn cleanup_snapshots(runtime: Runtime, dir: &Path) -> roble::Result<()> {
    let options = FactoryOptions {
        data_dir: dir.to_owned(),
        ..FactoryOptions::default()
    };
    let factory = Factory::new(StoreEnv::new(FileFs, runtime), options);
    factory.cleanup_snapshots(1).await
}
