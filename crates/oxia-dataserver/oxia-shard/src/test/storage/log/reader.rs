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

//! The tests of what a reader of a log says of it.

use super::*;
use crate::storage::log::tests::{
    NAMESPACE, SEGMENT_SIZE, copy_go_wal, entry_id, log_config_with, open_log, run, shard_dir,
};

#[compio::test]
async fn test_shard_log_offsets_of_an_empty_log() {
    run("empty", async |dir| {
        let config = log_config_with(&dir, SEGMENT_SIZE);
        let opened = open_log(&config, NAMESPACE, 0, INVALID_OFFSET).await;
        let mut log = opened.unwrap();
        log.reset(42, 0).await.unwrap();
        // What is before it is on the disk of the member all the same, in the database
        assert_eq!(
            (log.reader().start_offset(), log.reader().durable_offset()),
            (42, 41)
        );
        assert_eq!(log.reader().first_offset(), INVALID_OFFSET);
        assert_eq!(log.reader().last_offset(), INVALID_OFFSET);
        assert_eq!(log.reader().next_offset(), 42);
        let last = log.reader().last_entry_id().await.unwrap();
        assert_eq!(last, entry_id(INVALID_TERM, INVALID_OFFSET));
        log.close().await.unwrap();
    })
    .await;
}

/// The offsets and the terms of the entries are those of the log, also of one that Go wrote.
#[compio::test]
async fn test_shard_log_offsets_of_a_go_wal() {
    run("go-offsets", async |dir| {
        for (shard, entries) in [(0, 20), (1, 12)] {
            copy_go_wal(shard, &shard_dir(&dir, shard));
            let config = log_config_with(&dir, SEGMENT_SIZE);
            let opened = open_log(&config, NAMESPACE, shard, INVALID_OFFSET).await;
            let log = opened.unwrap();
            assert_eq!(
                (log.reader().start_offset(), log.reader().durable_offset()),
                (0, entries - 1),
                "shard {shard}"
            );
            assert_eq!(log.reader().first_offset(), 0, "shard {shard}");
            assert_eq!(log.reader().last_offset(), entries - 1, "shard {shard}");
            assert_eq!(log.reader().next_offset(), entries, "shard {shard}");
            assert_eq!(log.reader().entry_id(9).await.unwrap(), entry_id(1, 9));
            let last = log.reader().last_entry_id().await.unwrap();
            assert_eq!(last, entry_id(2, entries - 1));
            log.close().await.unwrap();
        }
    })
    .await;
}

/// An entry that isn't a `LogEntry` has no term.
#[compio::test]
async fn test_shard_log_entry_id_fails_on_an_undecodable_entry() {
    run("undecodable", async |dir| {
        let config = log_config_with(&dir, SEGMENT_SIZE);
        let opened = open_log(&config, NAMESPACE, 0, INVALID_OFFSET).await;
        let log = opened.unwrap();
        log.wal().append(0, &[0xff]).await.unwrap();
        let error = log.reader().last_entry_id().await.unwrap_err();
        assert!(
            matches!(error, ShardError::EntryInvalid { offset: 0, .. }),
            "{error}"
        );
        log.close().await.unwrap();
    })
    .await;
}
