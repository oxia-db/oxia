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
use std::path::Path;

use super::*;
use crate::kvstore::Comparison::Equal;
use crate::kvstore::tests::{
    DirFs, NAMESPACE, finish_install, found, get, new_kv, put_all, read_snapshot, simulate,
    simulate_on,
};

/// The fields that are not set take their defaults, which put the stores in
/// `data`. From `TestNewPebbleKVFactoryUsesDefaultOptions`, without the removal
/// of the snapshots, which are not ported yet.
#[test]
fn test_factory_uses_default_options() {
    simulate(async |factory, fs| {
        let config = FactoryConfig {
            data_dir: PathBuf::new(),
            cache_size_mb: 0,
            ..FactoryConfig::default()
        };
        let factory = Factory::new(fs.clone(), factory.env.runtime.clone(), config);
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
        let err = factory.load_snapshot("../escaped-ns", 7).await.unwrap_err();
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
        // After the backup, the mark of an install, the marker and the files of
        // the directory were looked for
        fs.fail_at(5);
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

/// As Go's `TestPebbleDatabaseGenerationCountsReplacementsAndDeletions`, but that a snapshot
/// replaces the database as it takes its place: until then, it loads beside the database, which can
/// be open.
#[test]
fn test_database_generation_counts_replacements_and_deletions() {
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

    let cleanup = || Runtime::block_on_compio(|runtime| remove_snapshots(runtime, &dir)).unwrap();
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

    let removed = Runtime::block_on_compio(|runtime| remove_snapshots(runtime, &dir)).unwrap();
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
async fn remove_snapshots(runtime: Runtime, dir: &Path) -> Result<(), DbError> {
    let config = FactoryConfig {
        data_dir: dir.to_owned(),
        ..FactoryConfig::default()
    };
    Factory::new(FileFs, runtime, config)
        .remove_snapshots(1)
        .await
}
