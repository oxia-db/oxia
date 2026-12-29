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

//! The tests of a store whose creation stops at any moment: at a failure, as the process dies, or as the machine
//! crashes. Not in the Go tests.

use oxia_key::compare::Encoder;
use roble::Fs;

use super::dir_fs::{DirFs, Stop};
use super::fixtures::*;
use crate::DbError;
use crate::kvstore::formats::MARKER_FILE_NAME;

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
                assert!(
                    sorting.is_none_or(|asked| asked == encoder),
                    "{stop:?} at {n}"
                );
                put_keys(&kv, 1).await;
                kv.close().await.unwrap();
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
        for key_sorting in [None, Some(Encoder::Natural), Some(Encoder::Hierarchical)] {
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
