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

use std::path::Path;

use crate::{NewTermConfig, Role};
use oxia_crc::Checksum;
use oxia_key::compare::Encoder;
use oxia_proto::replication::Feature;
use roble::sim::SimFs;

use super::fixtures::*;
use crate::error::ShardError;
use oxia_db::tests::{put, put_raw, puts, record_term, stored_checksum, write_entry};
use oxia_db::{Database, DatabaseReader, DbError, INVALID_OFFSET, INVALID_TERM, TermConfig};

#[compio::test]
async fn test_follower_restore_commit_offset() {
    simulate(async |env| {
        let mut db = env.open_db().await;
        let entry = write_entry(9, puts(vec![put("xx", "")]));
        apply(&mut db, &entry).await;
        record_term(&mut db, 6, &TermConfig::default(), 0)
            .await
            .unwrap();
        db.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 6);
        assert_eq!(fc.applied_offset().await, 9);
        assert_eq!(get_status(&fc).await.unwrap().head_offset, 9);
        let res = new_term(&fc, 7).await.unwrap();
        assert_eq!(head(&res), (INVALID_TERM, 9));
        assert_eq!(res.commit_offset, 9);
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_delete_shard_wrong_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 2).await.unwrap();
        let err = delete(&fc, 1).await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::TermInvalid {
                    term: 1,
                    current: 2
                }
            ),
            "{err}"
        );
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_invalid_namespace_does_not_escape_data_dir() {
    simulate(async |env| {
        let err = env.shard_in("../escaped-ns").open(None).await.unwrap_err();
        assert!(
            err.to_string().contains("invalid path traversal sequence"),
            "{err}"
        );
        assert!(
            env.fs
                .durable(Path::new("escaped-ns/shard-0/oxia-key-encoding-format"))
                .is_none()
        );
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_new_follower_controller_opens_database_with_term_key_sorting() {
    for (key_sorting, encoder) in [
        (Some(Encoder::Natural), Encoder::Natural),
        (Some(Encoder::Hierarchical), Encoder::Hierarchical),
        (None, Encoder::Hierarchical),
    ] {
        simulate(async move |env| {
            let config = NewTermConfig {
                key_sorting,
                ..NewTermConfig::default()
            };
            let fc = env.shard();
            new_term_with(&fc, 1, &config).await.unwrap();
            assert_eq!(fc.db().await.unwrap().key_sorting(), encoder);
            fc.close().await;
        })
        .await;
    }
}

#[compio::test]
async fn test_follower_controller_new_follower_controller_fails_on_corrupt_state() {
    for key in [&b"__oxia/term"[..], b"__oxia/commit-offset"] {
        run_on(SimFs::new(), Path::new(""), async |env| {
            let db = env.open_db().await;
            put_raw(&db, key, &[0xff, 0xff]).await;
            db.close().await.unwrap();

            // Again too: a store that the first left open would be locked
            for _ in 0..2 {
                let err = env.shard().open(None).await.unwrap_err();
                assert!(
                    matches!(&err, ShardError::DatabaseFailed(DbError::CorruptedRecord { key: k, .. }) if k == key),
                    "{err}"
                );
            }
        })
        .await;
    }
}

#[compio::test]
async fn test_follower_controller_reports_the_features_and_the_checksum_of_the_database() {
    simulate(async |env| {
        let fc = env.open().await;
        assert!(!fc.has_feature(Feature::FEATURE_DB_CHECKSUM).await);
        let checksum = stored_checksum(&fc.db().await.unwrap()).await;
        assert_eq!(checksum, Checksum(0));
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_new_follower_controller_applies_new_term_options() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        fc.close().await;

        let config = NewTermConfig {
            notifications_enabled: false,
            ..NewTermConfig::default()
        };
        let fc = env.shard();
        new_term_with(&fc, 2, &config).await.unwrap();
        assert_eq!(fc.term().await, 2);
        assert_eq!(fc.settled_role().await, Role::Fenced);
        let mut reader = fc.db().await.unwrap().notifications(INVALID_OFFSET);
        let read = reader.next().await;
        assert!(
            matches!(read, Err(DbError::NotificationsDisabled)),
            "{read:?}"
        );
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_new_follower_controller_fails_when_database_open_fails() {
    simulate(async |env| {
        // The first operation removes the snapshots of a previous run
        env.fs.fail_at(2);
        let opened = env.shard().open(None).await;
        env.fs.stop_failing();
        let err = opened.unwrap_err();
        assert!(matches!(err, ShardError::DatabaseFailed(_)), "{err}");
        env.open().await.close().await;
    })
    .await;
}

/// A follower whose log can't open closes the database that it opened.
#[compio::test]
async fn test_follower_controller_new_fails_when_the_log_cant_open() {
    simulate(async |env| {
        let shards = env.wal_dir.0.join(NAMESPACE);
        std::fs::create_dir_all(&shards).unwrap();
        // A file where the directory of the shard's log goes
        std::fs::write(shards.join(format!("shard-{SHARD}")), b"").unwrap();
        let opened = env.shard().open(None).await;
        let err = opened.unwrap_err();
        assert!(matches!(err, ShardError::LogFailed(_)), "{err}");
        // The database is closed: it opens again
        env.open_db().await.close().await.unwrap();
    })
    .await;
}
