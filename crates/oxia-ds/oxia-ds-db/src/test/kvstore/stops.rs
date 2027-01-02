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
use crate::kvstore::formats::MARKER_FILE_NAME;

/// What an open can ask for.
const SORTINGS: [Option<Encoder>; 3] = [None, Some(Encoder::Natural), Some(Encoder::Hierarchical)];

/// oxia#2631: a server that stops as it makes the store of a shard makes it at its next start, wherever it was, also if
/// that asks for another key sorting, or for none. Also over what a deletion that stopped left.
#[compio::test]
async fn test_store_whose_creation_stopped_is_made_again() {
    let cases = Stop::ALL.map(|stop| SORTINGS.map(|to| [(stop, to, false), (stop, to, true)]));
    for (stop, sorting, was_deleted) in cases.concat().concat() {
        for n in 1.. {
            let reached = simulate_on(DirFs::default(), async |factory, fs| {
                if was_deleted {
                    let kv = new_kv(&factory, Encoder::Natural).await;
                    kv.delete().await.unwrap();
                    let dir = factory.dir(NAMESPACE, 1);
                    for left in ["LOCK", "MANIFEST-000009"] {
                        fs.create(&dir.join(left)).await.unwrap();
                    }
                    fs.sync_dir(&dir).await.unwrap();
                }
                let making = async {
                    let made = factory.new_kv(NAMESPACE, 1, Some(Encoder::Natural));
                    made.await?.close().await
                };
                let (reached, _) = stop.at(n, &fs, making).await;
                let factory = cold(&factory);
                let kv = factory.new_kv(NAMESPACE, 1, sorting).await;
                let kv = kv.unwrap_or_else(|error| panic!("{stop:?} at {n}, {sorting:?}: {error}"));
                let encoder = kv.encoder();
                assert!(
                    sorting.is_none_or(|asked| asked == encoder),
                    "{stop:?} at {n}"
                );
                put_keys(&kv, 1).await;
                kv.close().await.unwrap();
                // It has nothing left to lose, also in a directory that the first server left
                fs.crash();
                // As its marker says, whose encoding the keys then have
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

/// oxia#2552: a server that stops as it deletes the store of a shard deletes it at its next start, wherever it was. As
/// `DeleteShard` does, it opens the store first, with its key sorting, another one, or none.
#[compio::test]
async fn test_store_whose_deletion_stopped_is_deleted_again() {
    for (stop, sorting) in Stop::ALL.map(|stop| SORTINGS.map(|to| (stop, to))).concat() {
        for n in 1.. {
            let reached = simulate_on(DirFs::default(), async |factory, fs| {
                let kv = new_kv(&factory, Encoder::Natural).await;
                put_keys(&kv, 1).await;
                kv.flush().await.unwrap();
                let (reached, _) = stop.at(n, &fs, kv.delete()).await;
                let factory = cold(&factory);
                let kv = factory.new_kv(NAMESPACE, 1, sorting).await;
                let kv = kv.unwrap_or_else(|error| panic!("{stop:?} at {n}, {sorting:?}: {error}"));
                kv.delete().await.unwrap();
                let left = fs.list(&factory.dir(NAMESPACE, 1)).await.unwrap();
                assert!(left.is_empty(), "{stop:?} at {n}, {sorting:?}: {left:?}");
                reached
            });
            if !reached.await {
                break;
            }
        }
    }
}

/// A store that lost the marker of its MANIFEST isn't one whose creation stopped: it held records, which the member
/// may have acknowledged. It is refused, whatever key sorting is asked for, and stays as it was, with its marker.
#[compio::test]
async fn test_store_without_the_marker_of_its_manifest_is_refused() {
    simulate_on(DirFs::default(), async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_keys(&kv, 1).await;
        kv.close().await.unwrap();
        let dir = factory.dir(NAMESPACE, 1);
        for entry in fs.list(&dir).await.unwrap() {
            if entry.name.to_string_lossy().starts_with("marker.manifest.") {
                fs.remove(&dir.join(entry.name)).await.unwrap();
            }
        }
        let left = files_in(&fs, &dir).await;
        for key_sorting in SORTINGS {
            let opened = cold(&factory).new_kv(NAMESPACE, 1, key_sorting).await;
            let error = opened.unwrap_err().to_string();
            assert!(error.contains("will not create a database"), "{error}");
            assert!(files_in(&fs, &dir).await == left, "{key_sorting:?}");
        }
    })
    .await;
}

/// A store that holds something, and whose marker is empty, as a crash can leave the one of a Go server, isn't one
/// whose creation stopped either: nobody knows the encoding of its keys.
#[compio::test]
async fn test_store_with_an_empty_marker_is_refused() {
    simulate_on(DirFs::default(), async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_keys(&kv, 1).await;
        kv.close().await.unwrap();
        let dir = factory.dir(NAMESPACE, 1);
        fs.create(&dir.join(MARKER_FILE_NAME)).await.unwrap();
        let left = files_in(&fs, &dir).await;
        let error = cold(&factory).new_kv(NAMESPACE, 1, None).await.unwrap_err();
        assert!(
            matches!(error, DbError::UnknownKeyEncoding { .. }),
            "{error}"
        );
        assert!(files_in(&fs, &dir).await == left);
    })
    .await;
}

/// A store without a marker is in the encoding before the markers, which is
/// refused, whatever key sorting is asked for (D20). Not in the Go tests,
/// where it is converted.
#[compio::test]
async fn test_check_convert_db_refuses_legacy_encoding() {
    simulate(async |factory, fs| {
        // Any of them beside the files that a deletion can leave
        let held = [
            "000001.sst",
            "000002.log",
            "CURRENT",
            "marker.manifest.000001.MANIFEST-000001",
        ];
        for (shard, name) in (0..).zip(held) {
            let dir = factory.dir(NAMESPACE, shard);
            fs.mkdir_all(&dir).await.unwrap();
            for name in [name, "LOCK", "MANIFEST-000001"] {
                fs.create(&dir.join(name)).await.unwrap();
            }
            for key_sorting in [None, Some(Encoder::Natural)] {
                let opened = factory.new_kv(NAMESPACE, shard, key_sorting).await;
                let err = opened.unwrap_err();
                assert!(matches!(err, DbError::LegacyEncoding { .. }), "{err}");
                assert!(
                    err.to_string().contains("has no key encoding marker"),
                    "{err}"
                );
            }
        }
    })
    .await;
}
