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

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use oxia_key::compare::Encoder;
use roble::{Disk, FileFs, Fs, WriteBuf};

use super::super::*;
use super::dir_fs::{DirFs, Stop};
use super::fixtures::*;
use crate::kvstore::Comparison::Equal;
use crate::kvstore::formats::{make_db_backup_path, rename_durably};
use crate::{DbError, Factory, FactoryConfig};

/// A snapshot of a store replaces the store of another, as Go's
/// `TestPebbleSnapshot_Loader`, with the files of a closed store for the
/// checkpoint: test_kv_snapshot_installs_through_the_loader takes them with
/// a snapshot.
#[compio::test]
async fn test_snapshot_loader() {
    simulate_on(DirFs::default(), async |factory, fs| {
        let chunks = snapshot_files(&factory, &fs, 100).await;
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_all(&kv, &[b"my-key-2"]).await;
        kv.close().await.unwrap();

        let mut loader = factory.load_snapshot(NAMESPACE, 1).await.unwrap();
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

        assert!(finish_install(&factory).await);
        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Natural);
        assert_keys(&kv, 100).await;
        let mut buf = GetBuf::new();
        let found = kv
            .get(
                b"my-key-2",
                Equal,
                IteratorConfig::NO_INTERNAL_KEYS,
                &mut buf,
            )
            .await
            .unwrap();
        assert!(!found);
        kv.close().await.unwrap();
    })
    .await;
}

/// The installed store survives a crash, which loses what wasn't synced, as
/// Go's `TestPebbleSnapshotLoader_SurvivesMachineCrash`.
#[compio::test]
async fn test_snapshot_loader_survives_machine_crash() {
    for open_before_crash in [false, true] {
        simulate_on(DirFs::default(), async |factory, fs| {
            let chunks = snapshot_files(&factory, &fs, 100).await;
            new_kv(&factory, Encoder::Natural)
                .await
                .close()
                .await
                .unwrap();
            let mut loader = factory.load_snapshot(NAMESPACE, 1).await.unwrap();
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
                assert!(finish_install(&factory).await);
                let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
                kv.close().await.unwrap();
            }
            fs.crash();

            // Its own log stays
            assert_eq!(finish_install(&factory).await, !open_before_crash);
            let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
            assert_eq!(kv.encoder(), Encoder::Natural);
            assert_keys(&kv, 100).await;
            kv.close().await.unwrap();
        })
        .await;
    }
}

/// What an installation finds.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Found {
    Store,
    /// The store, and the backup that an earlier replacement left.
    StoreAndBackup,
    /// The store in its backup, which an earlier replacement left there.
    BackupOnly,
}

/// An installation that stops, at any of its operations of the filesystem,
/// leaves the store that it replaces or the new one, whole: the next open finds
/// it, in its own encoding, and a crash after that open changes nothing. As
/// Go's `TestPebbleSnapshotLoaderLeavesWholeDatabaseWhereverItStops`. The log of
/// the shard goes with the store that it is of, and never with the other one.
#[compio::test]
async fn test_snapshot_loader_leaves_a_whole_store_wherever_it_stops() {
    for found in [Found::Store, Found::StoreAndBackup, Found::BackupOnly] {
        for stop in Stop::ALL {
            let mut installed = Vec::new();
            for n in 1.. {
                let (completed, new) = stop_installation(found, stop, n).await;
                assert!(new || !completed, "{found:?}, {stop:?} at {n}");
                installed.push(new);
                if completed {
                    break;
                }
            }
            // The old store until one of the operations, and the new one from it on
            assert!(installed.is_sorted(), "{found:?}, {stop:?}: {installed:?}");
            assert!(!installed[0], "{found:?}, {stop:?}");
        }
    }
}

/// Stops the installation of a snapshot at its operation `n`. Returns whether
/// it completed before, and whether the store is the new one.
async fn stop_installation(found: Found, stop: Stop, n: u64) -> (bool, bool) {
    simulate_on(DirFs::default(), async |factory, fs| {
        let files = snapshot_files(&factory, &fs, 100).await;
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_all(&kv, &[b"old"]).await;
        kv.close().await.unwrap();
        let dir = factory.dir(NAMESPACE, 1);
        let backup = make_db_backup_path(&dir);
        match found {
            Found::Store => {}
            Found::StoreAndBackup => {
                fs.create(&backup.join("MANIFEST-000001")).await.unwrap();
                fs.sync_dir(&backup).await.unwrap();
            }
            Found::BackupOnly => {
                fs.rename(&dir, &backup).await.unwrap();
                fs.sync_dir(dir.parent().unwrap()).await.unwrap();
            }
        }

        let (reached, completed) = stop.at(n, &fs, install(&factory, &files)).await;
        // The operation that fails fails the installation
        assert_ne!(reached, completed, "{found:?}, {stop:?} at {n}");

        let restart = || cold(&factory);
        let log_goes = finish_install(&restart()).await;
        // No crash brings the old store back without its log
        fs.crash();
        let new = holds_snapshot(&restart()).await;
        assert_eq!(log_goes, new, "{found:?}, {stop:?} at {n}");
        assert!(fs.list(&backup).await.unwrap().is_empty());
        fs.crash();
        assert!(!finish_install(&restart()).await, "{found:?} at {n}");
        let still_new = holds_snapshot(&restart()).await;
        assert_eq!(new, still_new, "{found:?}, {stop:?} at {n}");
        install(&factory, &files).await.unwrap();
        assert!(finish_install(&factory).await);
        assert!(holds_snapshot(&factory).await);
        (completed, new)
    })
    .await
}

/// Installs `files`, those of [`snapshot_files`], as the store of shard 1, as a
/// follower does.
async fn install<F: Fs>(factory: &Factory<F>, files: &[(String, Vec<u8>)]) -> Result<(), DbError> {
    let mut loader = factory.load_snapshot(NAMESPACE, 1).await?;
    let installed = async {
        for (name, content) in files {
            let (first, last) = content.split_at(content.len() / 2);
            loader.add_chunk(name, 0, 2, first).await?;
            loader.add_chunk(name, 1, 2, last).await?;
        }
        loader.complete().await
    };
    let installed = installed.await;
    let closed = loader.close().await;
    installed.and(closed)
}

/// Whether the store of shard 1 is the one that [`install`] installs, and not
/// the one of the key "old". Either is whole, and in the natural encoding.
async fn holds_snapshot<F: Fs>(factory: &Factory<F>) -> bool {
    let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
    assert_eq!(kv.encoder(), Encoder::Natural);
    let keys = scan_all_keys(&kv, NO_INTERNAL_KEYS).await;
    let new = keys != [b"old"];
    if new {
        assert_eq!(keys.len(), 100, "{:?}", texts(&keys));
        assert_keys(&kv, 100).await;
    }
    kv.close().await.unwrap();
    new
}

/// The store of an install that isn't finished doesn't open, nor convert: its copy wouldn't say
/// that the log isn't its own. Wherever the end of the install stops, the log is gone by the time
/// the store opens, and no crash has a later one removed.
#[compio::test]
async fn test_finish_install_removes_the_log_until_it_ends() {
    for stop in Stop::ALL {
        for n in 1.. {
            let ended = simulate_on(DirFs::default(), async |factory, fs| {
                assert!(!finish_install(&factory).await, "there is no store");
                let files = snapshot_files(&factory, &fs, 100).await;
                install(&factory, &files).await.unwrap();
                for key_sorting in [None, Some(Encoder::Hierarchical)] {
                    let err = factory.new_kv(NAMESPACE, 1, key_sorting).await.unwrap_err();
                    assert!(matches!(err, DbError::UnfinishedInstall { .. }), "{err}");
                    let dir = factory.dir(NAMESPACE, 1);
                    assert!(err.to_string().contains(dir.to_str().unwrap()), "{err}");
                }

                let mut removed = false;
                let remove_log = async || {
                    removed = true;
                    Ok::<_, DbError>(())
                };
                let finishing = factory.finish_install(NAMESPACE, 1, remove_log);
                let (reached, ended) = stop.at(n, &fs, finishing).await;
                assert_ne!(reached, ended, "{stop:?} at {n}");
                let removed_again = finish_install(&cold(&factory)).await;
                assert!(removed || removed_again, "{stop:?} at {n}");
                assert!(!(ended && removed_again), "{stop:?} at {n}");
                assert!(holds_snapshot(&cold(&factory)).await);
                fs.crash();
                assert!(!finish_install(&cold(&factory)).await, "{stop:?} at {n}");
                ended
            })
            .await;
            if ended {
                break;
            }
        }
    }
}

/// A log that can't be removed is left to the next call, and the install with it.
#[compio::test]
async fn test_finish_install_fails_as_the_removal_of_the_log_does() {
    simulate_on(DirFs::default(), async |factory, fs| {
        let files = snapshot_files(&factory, &fs, 100).await;
        install(&factory, &files).await.unwrap();
        let remove_log = async || Err(DbError::Closed);
        let finished = factory.finish_install(NAMESPACE, 1, remove_log).await;
        assert!(matches!(finished, Err(DbError::Closed)));
        assert!(finish_install(&factory).await);
        assert!(!finish_install(&factory).await);

        let escaped = factory.finish_install("../other", 1, async || Ok::<_, DbError>(()));
        let err = escaped.await.unwrap_err();
        assert!(matches!(err, DbError::InvalidNamespace(_)), "{err}");
    })
    .await;
}

/// A Go server marks no install. The backup that one left, as it died right after its last rename,
/// goes once the snapshot is in its place for good: a crash brings no missing store.
#[compio::test]
async fn test_open_after_an_install_of_a_go_server_survives_a_crash() {
    simulate_on(DirFs::default(), async |factory, fs| {
        let files = snapshot_files(&factory, &fs, 100).await;
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_all(&kv, &[b"old"]).await;
        kv.close().await.unwrap();
        let mut loader = factory.load_snapshot(NAMESPACE, 1).await.unwrap();
        for (name, content) in &files {
            loader.add_chunk(name, 0, 1, content).await.unwrap();
        }
        loader.finish().await.unwrap();
        let (dir, staged) = (factory.dir(NAMESPACE, 1), loader.staged_dir().to_owned());
        remove_install_mark(&fs, &staged).await.unwrap();
        let backup = make_db_backup_path(&dir);
        rename_durably(&fs, &dir, &backup).await.unwrap();
        fs.rename(&staged, &dir).await.unwrap();

        let factory = cold(&factory);
        assert!(!finish_install(&factory).await);
        assert!(holds_snapshot(&factory).await);
        assert!(fs.list(&backup).await.unwrap().is_empty());
        fs.crash();
        assert!(holds_snapshot(&cold(&factory)).await);
    })
    .await;
}

/// A Go server removes the directory of the snapshots as it starts. One that didn't open the shard
/// leaves the end of its install to this server.
#[compio::test]
async fn test_finish_install_without_the_directory_of_the_snapshots() {
    on_disk("finish-install", async |factory, fs| {
        let files = snapshot_files(&factory, &fs, 100).await;
        install(&factory, &files).await.unwrap();
        std::fs::remove_dir_all(factory.config.data_dir.join("snapshots")).unwrap();
        assert!(finish_install(&factory).await);
        assert!(holds_snapshot(&factory).await);
    })
    .await;
}

/// On disk, the installation replaces the store in the steps of
/// `docs/rust/4-compatibility.md` §2.3, each synced before the next one.
#[compio::test]
async fn test_snapshot_loader_syncs_each_step_before_the_next() {
    on_disk("loader-steps", async |factory, fs| {
        let files = snapshot_files(&factory, &fs, 100).await;
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_all(&kv, &[b"old"]).await;
        kv.close().await.unwrap();
        let dir = factory.dir(NAMESPACE, 1);
        let backup = make_db_backup_path(&dir);
        std::fs::create_dir(&backup).unwrap();
        std::fs::write(backup.join("MANIFEST-000001"), b"stale").unwrap();

        let steps = Rc::new(RefCell::new(Vec::new()));
        let recorded = Rc::clone(&steps);
        fs.fail_when(move |op, path| {
            let path = match op {
                Op::Rename | Op::SyncDir => path,
                Op::Remove => path.parent().unwrap(),
                _ => return false,
            };
            let mut steps = recorded.borrow_mut();
            if steps.last() != Some(&(op, path.to_owned())) {
                steps.push((op, path.to_owned()));
            }
            false
        });
        install(&factory, &files).await.unwrap();
        let installed = steps.take();
        assert!(finish_install(&factory).await);
        let finished = steps.take();
        fs.heal();

        let namespace = dir.parent().unwrap().to_owned();
        let data = namespace.parent().unwrap().to_owned();
        let snapshots = data.join("snapshots").join("shard-1");
        let staged = snapshots.join("install-1");
        assert_eq!(
            installed,
            [
                // The namespace may be new
                (Op::SyncDir, data),
                (Op::SyncDir, staged.clone()),
                // The backup that an earlier replacement left goes once its
                // store is durable, which can have been a snapshot
                (Op::SyncDir, namespace.clone()),
                (Op::SyncDir, snapshots.clone()),
                (Op::Remove, backup.clone()),
                (Op::SyncDir, backup.clone()),
                (Op::Rename, dir.clone()),
                (Op::SyncDir, namespace.clone()),
                (Op::Rename, staged),
                (Op::SyncDir, namespace.clone()),
                (Op::SyncDir, snapshots.clone()),
                (Op::Remove, backup),
            ]
        );
        assert_eq!(
            finished,
            [
                // The process may have died right after the rename
                (Op::SyncDir, namespace),
                (Op::SyncDir, snapshots),
                // The mark, once the log is gone
                (Op::Remove, dir.clone()),
                (Op::SyncDir, dir),
            ]
        );
        assert!(holds_snapshot(&factory).await);
    })
    .await;
}

/// The files that an installation wrote before the process died aren't
/// installed with those of the next one, and the checkpoints of the shard,
/// which are beside them, stay. The mark of the install, which is in their place
/// until it is finished, has a name that Pebble removes as it opens a store.
#[compio::test]
async fn test_snapshot_loader_starts_from_no_file() {
    simulate_on(DirFs::default(), async |factory, fs| {
        let files = snapshot_files(&factory, &fs, 100).await;
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_all(&kv, &[b"old"]).await;
        let mut checkpoint = kv.snapshot().await.unwrap();
        kv.close().await.unwrap();
        let mut dead = factory.load_snapshot(NAMESPACE, 1).await.unwrap();
        dead.add_chunk("000099.sst", 0, 1, b"stray").await.unwrap();
        drop(dead);

        install(&factory, &files).await.unwrap();
        let mut installed: Vec<_> = files.iter().map(|(name, _)| name.as_str()).collect();
        installed.push("temporary.000000.dbtmp");
        installed.sort_unstable();
        let dir = factory.dir(NAMESPACE, 1);
        let found = fs.list(&dir).await.unwrap();
        let found: Vec<_> = found
            .iter()
            .map(|entry| entry.name.to_str().unwrap())
            .collect();
        assert_eq!(found, installed);
        assert!(!read_snapshot(&mut checkpoint).await.is_empty());
        checkpoint.close().await.unwrap();
    })
    .await;
}

/// As Go's `TestPebbleSnapshotLoaderCompleteRejectsUnfinishedFile`: a snapshot
/// whose last file isn't finished isn't installed.
#[compio::test]
async fn test_snapshot_loader_complete_rejects_unfinished_file() {
    simulate_on(DirFs::default(), async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_all(&kv, &[b"old"]).await;
        kv.close().await.unwrap();
        let mut loader = factory.load_snapshot(NAMESPACE, 1).await.unwrap();
        loader.add_chunk("a", 0, 2, b"first").await.unwrap();
        let err = loader.complete().await.unwrap_err();
        assert!(err.to_string().contains("last file not finished"), "{err}");
        loader.close().await.unwrap();
        assert!(!holds_snapshot(&factory).await);
        let staged = Path::new("data/snapshots/shard-1/install-1");
        assert!(fs.list(staged).await.unwrap().is_empty());
    })
    .await;
}

/// Two loads of a shard have a directory each. The files that the shard removes as it opens don't come back
/// whole: a load that goes on ends as it finishes, and leaves none.
#[compio::test]
async fn a_load_whose_files_were_removed_is_no_snapshot() {
    simulate_on(DirFs::default(), async |factory, fs| {
        let files = snapshot_files(&factory, &fs, 100).await;
        let mut removed = factory.load_snapshot(NAMESPACE, 1).await.unwrap();
        let (last, others) = files.split_last().unwrap();
        for (name, content) in others {
            removed.add_chunk(name, 0, 1, content).await.unwrap();
        }
        // As `remove_snapshots` does, but this filesystem lists no directory
        remove_all(&fs, removed.staged_dir()).await.unwrap();
        let mut next = factory.load_snapshot(NAMESPACE, 1).await.unwrap();
        removed.add_chunk(&last.0, 0, 1, &last.1).await.unwrap();
        for (name, content) in &files {
            next.add_chunk(name, 0, 1, content).await.unwrap();
        }
        let err = removed.finish().await.unwrap_err();
        assert!(err.to_string().contains("files removed"), "{err}");
        let staged = removed.staged_dir().to_owned();
        removed.close().await.unwrap();
        assert!(fs.list(&staged).await.unwrap().is_empty());
        next.complete().await.unwrap();
        next.close().await.unwrap();
        assert!(finish_install(&factory).await);
        assert!(holds_snapshot(&factory).await);
    })
    .await;
}

/// As Go's `TestPebbleSnapshotLoader_RejectsPathTraversal`.
#[compio::test]
async fn test_snapshot_loader_rejects_path_traversal() {
    simulate(async |factory, _| {
        let mut loader = factory.load_snapshot(NAMESPACE, 1).await.unwrap();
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
    })
    .await;
}

/// As Go's `TestPebbleFactoryNewSnapshotLoaderRejectsEmptyNamespace`.
#[compio::test]
async fn test_factory_new_snapshot_loader_rejects_empty_namespace() {
    simulate(async |factory, _| {
        let err = factory.load_snapshot("", 1).await.unwrap_err();
        assert!(
            err.to_string().contains("namespace must not be empty"),
            "{err}"
        );
    })
    .await;
}

/// As Go's `TestPebbleSnapshotLoaderAddChunkRejectsUnfinishedFile`, and a
/// chunk of no file, where Go would dereference a nil file.
#[compio::test]
async fn test_snapshot_loader_add_chunk_rejects_unfinished_file() {
    simulate(async |factory, _| {
        let mut loader = factory.load_snapshot(NAMESPACE, 1).await.unwrap();
        let err = loader.add_chunk("b", 1, 2, b"other").await.unwrap_err();
        assert_eq!(err.to_string(), "Inconsistent snapshot: chunk of no file");
        loader.add_chunk("a", 0, 2, b"first").await.unwrap();
        let err = loader.add_chunk("b", 0, 1, b"other").await.unwrap_err();
        assert!(
            err.to_string().contains("previous file not finished"),
            "{err}"
        );
        loader.close().await.unwrap();
    })
    .await;
}

/// As Go's `TestPebbleSnapshotLoaderFailsOnFilesystemErrors`: each operation
/// of the filesystem that fails fails the step of the loader that runs it, and
/// the loader leaves no file that it wrote.
#[compio::test]
async fn test_snapshot_loader_fails_on_filesystem_errors() {
    let staged = Path::new("data/snapshots/shard-1/install-1");
    let mut failed = Vec::new();
    for n in 1.. {
        let step = simulate_on(DirFs::default(), async |factory, fs| {
            // One to remove, that a dead process left
            fs.create(&staged.join("stray")).await.unwrap();
            let end = fs.ops() + n;
            fs.fail_at(n);
            let Ok(mut loader) = factory.load_snapshot(NAMESPACE, 1).await else {
                assert!(fs.ops() >= end, "fails before {n}");
                return Some("new_snapshot_loader");
            };
            let step = if loader.add_chunk("a", 0, 1, b"content").await.is_err() {
                Some("add_chunk")
            } else if loader.complete().await.is_err() {
                Some("complete")
            } else {
                None
            };
            // The operation that fails fails the step
            assert_eq!(step.is_some(), fs.ops() >= end, "{step:?} at {n}");
            fs.stop_failing();
            loader.close().await.unwrap();
            assert!(fs.list(staged).await.unwrap().is_empty(), "{n}");
            step
        })
        .await;
        let Some(step) = step else { break };
        failed.push(step);
    }
    failed.dedup();
    assert_eq!(failed, ["new_snapshot_loader", "add_chunk", "complete"]);
}

/// On a real filesystem, where the list of a missing directory fails: a
/// snapshot that isn't completed, and one that is, where there is no store.
/// Another failure of a list fails the loader.
#[compio::test]
async fn test_snapshot_loader_on_files() {
    let dir = std::env::temp_dir().join(format!("oxia-snapshot-loader-{}", std::process::id()));
    let config = FactoryConfig {
        data_dir: dir.clone(),
        cache_size_mb: 1,
        ..FactoryConfig::default()
    };
    let factory = Factory::new(FileFs, config);
    let mut loader = factory.load_snapshot(NAMESPACE, 1).await.unwrap();
    loader.add_chunk("a", 0, 2, b"first").await.unwrap();
    loader.close().await.unwrap();
    let store = factory.dir(NAMESPACE, 1);
    assert!(!store.exists());
    let mut loader = factory.load_snapshot(NAMESPACE, 1).await.unwrap();
    loader.add_chunk("b", 0, 1, b"content").await.unwrap();
    loader.complete().await.unwrap();
    loader.close().await.unwrap();
    assert!(!store.join("a").exists());
    assert_eq!(std::fs::read(store.join("b")).unwrap(), b"content");

    let snapshots = dir.join("snapshots");
    std::fs::write(snapshots.join("shard-2"), b"a file").unwrap();
    factory.load_snapshot(NAMESPACE, 2).await.unwrap_err();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// As Go's `TestPebbleSnapshot`: the chunks of a snapshot, written into the
/// directory of another store, make a store that holds the keys, and closing
/// the snapshot removes its files.
#[compio::test]
async fn test_kv_snapshot() {
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_keys(&kv, 100).await;
        let mut snapshot = kv.snapshot().await.unwrap();
        assert_eq!(
            snapshot.base_path(),
            Path::new("data/snapshots/shard-1/snapshot-1")
        );

        let config = FactoryConfig {
            data_dir: PathBuf::from("copy"),
            ..factory.config.clone()
        };
        let copy = Factory::new(fs.clone(), config);
        let copy_dir = copy.dir(NAMESPACE, 1);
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
    })
    .await;
}

/// A snapshot, installed by a loader, replaces the store of another shard, as
/// the snapshot of a leader replaces the store of a follower: the part of
/// Go's `TestPebbleSnapshot_Loader` that takes the snapshot of a store.
#[compio::test]
async fn test_kv_snapshot_installs_through_the_loader() {
    simulate_on(DirFs::default(), async |factory, _| {
        let kv = factory
            .new_kv(NAMESPACE, 2, Some(Encoder::Hierarchical))
            .await
            .unwrap();
        put_keys(&kv, 100).await;
        let mut snapshot = kv.snapshot().await.unwrap();
        let mut loader = factory.load_snapshot(NAMESPACE, 1).await.unwrap();
        for chunk in read_snapshot(&mut snapshot).await {
            // As a leader sends it: the message takes the bytes of the chunk
            let name = chunk.name().to_owned();
            let (index, total_count) = (chunk.index(), chunk.total_count());
            let content = chunk.into_content();
            loader
                .add_chunk(&name, index, total_count, &content)
                .await
                .unwrap();
        }
        loader.complete().await.unwrap();
        loader.close().await.unwrap();
        snapshot.close().await.unwrap();
        kv.close().await.unwrap();

        assert!(finish_install(&factory).await);
        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Hierarchical);
        assert_keys(&kv, 100).await;
        kv.close().await.unwrap();
    })
    .await;
}

/// As Go's `TestPebbleSnapshotPathsStayUniqueAcrossReopen`.
#[compio::test]
async fn test_kv_snapshot_paths_stay_unique_across_reopen() {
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
    })
    .await;
}
