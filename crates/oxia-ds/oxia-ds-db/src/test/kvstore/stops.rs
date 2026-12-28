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

//! The tests of a store whose creation, or deletion, stops at any moment: at a failure, as the process dies, or as the
//! machine crashes. Not in the Go tests.

use oxia_key::compare::Encoder;
use roble::Fs;

use super::dir_fs::{DirFs, Stop};
use super::fixtures::*;
use crate::DbError;
use crate::kvstore::formats::holds_files;

/// oxia#2631: a server that stops as it makes the store of a shard makes it at its next start, wherever it was, also if
/// that asks for another key sorting, or for none.
#[compio::test]
async fn test_store_whose_creation_stopped_is_made_again() {
    let sortings = [None, Some(Encoder::Natural), Some(Encoder::Hierarchical)];
    for (stop, sorting) in Stop::ALL.map(|stop| sortings.map(|to| (stop, to))).concat() {
        for n in 1.. {
            let reached = simulate_on(DirFs::default(), async |factory, fs| {
                let making = async {
                    let made = factory.new_kv(NAMESPACE, 1, Some(Encoder::Natural));
                    made.await?.close().await
                };
                let (reached, _) = stop.at(n, &fs, making).await;
                let factory = cold(&factory);
                let kv = factory.new_kv(NAMESPACE, 1, sorting).await;
                let kv = kv.unwrap_or_else(|error| panic!("{stop:?} at {n}, {sorting:?}: {error}"));
                let encoder = kv.encoder();
                put_keys(&kv, 1).await;
                kv.close().await.unwrap();
                let kv = cold(&factory).new_kv(NAMESPACE, 1, None).await.unwrap();
                assert_eq!(kv.encoder(), encoder);
                assert_keys(&kv, 1).await;
                kv.close().await.unwrap();
                reached
            });
            if !reached.await {
                break;
            }
        }
    }
}

/// A store that lost the marker of its MANIFEST isn't one whose creation stopped: it held records, which the member
/// may have acknowledged. It is refused, and nothing of it goes.
#[compio::test]
async fn test_store_without_the_marker_of_its_manifest_is_refused() {
    simulate_on(DirFs::default(), async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_keys(&kv, 1).await;
        kv.close().await.unwrap();
        let dir = factory.dir(NAMESPACE, 1);
        let names = async || {
            let entries = fs.list(&dir).await.unwrap();
            let names = entries.iter().map(|entry| entry.name.clone());
            names.collect::<Vec<_>>()
        };
        for name in names().await {
            if name.to_string_lossy().starts_with("marker.manifest.") {
                fs.remove(&dir.join(name)).await.unwrap();
            }
        }
        let left = names().await;
        for key_sorting in [None, Some(Encoder::Natural)] {
            let opened = cold(&factory).new_kv(NAMESPACE, 1, key_sorting).await;
            let error = opened.unwrap_err().to_string();
            assert!(error.contains("holds no marker.manifest.* file"), "{error}");
        }
        assert_eq!(names().await, left);
    })
    .await;
}

/// oxia#2552: a server that stops as it deletes the store of a shard has the store whole at its next start, or none, and
/// can delete it. What was in its place before doesn't come back.
#[compio::test]
async fn test_store_whose_deletion_stopped_is_deleted_again() {
    for stop in Stop::ALL {
        for n in 1.. {
            let reached = simulate_on(DirFs::default(), async |factory, fs| {
                let kv = new_kv(&factory, Encoder::Natural).await;
                put_keys(&kv, 1).await;
                kv.close().await.unwrap();
                // It leaves a backup, whose removal nothing made durable yet
                let kv = new_kv(&factory, Encoder::Hierarchical).await;
                let (reached, deleted) = stop.at(n, &fs, kv.delete()).await;
                for is_deleted in [deleted, true] {
                    let factory = cold(&factory);
                    // As the shard does before it opens its database
                    factory.remove_snapshots(1).await.unwrap();
                    let kv = factory.new_kv(NAMESPACE, 1, None).await;
                    let kv = kv.unwrap_or_else(|error| panic!("{stop:?} at {n}: {error}"));
                    // A new one, without a key sorting, has no table
                    let entries = fs.list(&factory.dir(NAMESPACE, 1)).await.unwrap();
                    let mut names = entries.iter().map(|entry| &entry.name);
                    let is_there =
                        names.any(|name| name.extension().is_some_and(|ext| ext == "sst"));
                    assert!(!(is_deleted && is_there), "{stop:?} at {n}");
                    if is_there {
                        assert_eq!(kv.encoder(), Encoder::Hierarchical);
                        assert_keys(&kv, 1).await;
                    }
                    kv.delete().await.unwrap();
                    fs.crash();
                }
                let snapshots = factory.snapshots_dir(1);
                assert!(!holds_files(&fs, &snapshots.join("deleted")).await.unwrap());
                reached
            });
            if !reached.await {
                break;
            }
        }
    }
}

/// oxia#2551: a power loss keeps a store that was opened, with what it flushed: the names of its directory and of the one
/// of the namespace are durable. Also of one that is there already, as who made it may have died before.
#[compio::test]
async fn test_store_survives_a_crash_once_it_opened() {
    for is_there in [false, true] {
        simulate_on(DirFs::default(), async |factory, fs| {
            if is_there {
                fs.mkdir_all(&factory.dir(NAMESPACE, 1)).await.unwrap();
            }
            let kv = new_kv(&factory, Encoder::Natural).await;
            put_keys(&kv, 1).await;
            kv.flush().await.unwrap();
            // Its process dies too
            drop(kv);
            fs.crash();
            let kv = cold(&factory).new_kv(NAMESPACE, 1, None).await.unwrap();
            assert_keys(&kv, 1).await;
            kv.close().await.unwrap();
        })
        .await;
    }
}

/// The same for the first store of a namespace on this server that is a snapshot.
#[compio::test]
async fn test_first_store_that_is_a_snapshot_survives_a_crash() {
    simulate_on(DirFs::default(), async |factory, fs| {
        let mut loader = factory.load_snapshot("another", 1).await.unwrap();
        for (name, content) in snapshot_files(&factory, &fs, 1).await {
            loader.add_chunk(&name, 0, 1, &content).await.unwrap();
        }
        loader.complete().await.unwrap();
        loader.close().await.unwrap();
        fs.crash();
        let factory = cold(&factory);
        let removed = async || Ok::<_, DbError>(());
        factory.finish_install("another", 1, removed).await.unwrap();
        let kv = factory.new_kv("another", 1, None).await.unwrap();
        assert_keys(&kv, 1).await;
        kv.close().await.unwrap();
    })
    .await;
}
