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

//! The tests of a store whose machine loses power once it opened. Not in the Go tests.

use oxia_key::compare::Encoder;
use roble::Fs;

use super::dir_fs::DirFs;
use super::fixtures::*;
use crate::DbError;

/// oxia#2551: a power loss keeps a store that was opened, with what it flushed: the names of its directory and of the
/// one of the namespace are durable. Also of one that is there already, as who made it may have died before.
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

/// The same for a store that was converted as it opened: what replaced it is in a directory of another name before.
#[compio::test]
async fn test_converted_store_survives_a_crash_once_it_opened() {
    simulate_on(DirFs::default(), async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_keys(&kv, 1).await;
        kv.close().await.unwrap();
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        drop(kv);
        fs.crash();
        let kv = cold(&factory).new_kv(NAMESPACE, 1, None).await.unwrap();
        assert_keys(&kv, 1).await;
        kv.close().await.unwrap();
    })
    .await;
}
