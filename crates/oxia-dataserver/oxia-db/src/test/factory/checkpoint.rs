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

use oxia_key::compare::Encoder;

use super::*;
use crate::tests::{put, puts, record_term, simulate, write};
use crate::{Database, DatabaseReader, TermConfig};

/// As Go's `TestReadCheckpointReturnsTheCommitOffsetAndTermOfTheFiles`.
#[compio::test]
async fn test_read_checkpoint_returns_the_commit_offset_and_term_of_the_files() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        record_term(&mut db, 3, &TermConfig::default(), 0)
            .await
            .unwrap();
        for offset in 0..5 {
            write(&mut db, &puts(vec![put("k", "v")]), offset)
                .await
                .unwrap();
        }

        let snapshot = db.reader().snapshot().await.unwrap();
        // The files are what the checkpoint is: a later write doesn't change
        // them
        write(&mut db, &puts(vec![put("k", "w")]), 5).await.unwrap();

        let read = stores.factory.read_checkpoint(snapshot.base_path()).await;
        let state = CheckpointState {
            applied_offset: 4,
            term: 3,
        };
        assert_eq!(read.unwrap(), state);
        let path = snapshot.base_path().to_owned();
        snapshot.close().await.unwrap();
        assert!(stores.fs.list(&path).await.unwrap().is_empty());
        db.close().await.unwrap();
    })
    .await;
}

/// As Go's `TestReadCheckpointFailsWithoutDatabase`.
#[compio::test]
async fn test_read_checkpoint_fails_without_database() {
    simulate(async move |stores| {
        let read = stores.factory.read_checkpoint(Path::new("empty")).await;
        let err = read.unwrap_err();
        assert!(
            err.to_string().starts_with("failed to open the checkpoint"),
            "{err}"
        );
    })
    .await;
}

/// As Go's `TestReadCheckpointFailsOnCorruptState`.
#[compio::test]
async fn test_read_checkpoint_fails_on_corrupt_state() {
    for (key, message) in [
        (
            COMMIT_OFFSET_KEY,
            "failed to read the commit offset of the checkpoint",
        ),
        (TERM_KEY, "failed to read the term of the checkpoint"),
    ] {
        simulate(async move |stores| {
            let kv = stores
                .factory
                .new_kv("ns", 1, Some(Encoder::Natural))
                .await
                .unwrap();
            let mut batch = kv.write_batch();
            batch.put(key, &[0xff, 0xff]).unwrap();
            batch.commit().await.unwrap();
            let snapshot = kv.snapshot().await.unwrap();

            let read = stores.factory.read_checkpoint(snapshot.base_path()).await;
            let err = read.unwrap_err();
            assert!(err.to_string().starts_with(message), "{err}");
            snapshot.close().await.unwrap();
            kv.close().await.unwrap();
        })
        .await;
    }
}
