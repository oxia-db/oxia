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

use crate::Shard;
use roble::sim::SimFs;

use super::fixtures::*;
use crate::error::ShardError;
use oxia_db::tests::put_raw;
use oxia_db::{Database, DbError};

#[test]
fn test_follower_invalid_namespace_does_not_escape_data_dir() {
    simulate(async |env| {
        let err = env.shard().open("../escaped-ns", None).await.unwrap_err();
        assert!(
            err.to_string().contains("invalid path traversal sequence"),
            "{err}"
        );
        assert!(
            env.fs
                .durable(Path::new("escaped-ns/shard-0/oxia-key-encoding-format"))
                .is_none()
        );
    });
}

#[test]
fn test_follower_controller_new_follower_controller_fails_on_corrupt_state() {
    for key in [&b"__oxia/term"[..], b"__oxia/commit-offset"] {
        run_on(SimFs::new(), Path::new(""), async |env| {
            let db = env.open_db().await;
            put_raw(&db, key, &[0xff, 0xff]).await;
            db.close().await.unwrap();

            // Again too: a store that the first left open would be locked
            for _ in 0..2 {
                let err = env.shard().open(NAMESPACE, None).await.unwrap_err();
                assert!(
                    matches!(&err, ShardError::Db(DbError::CorruptedRecord { key: k, .. }) if k == key),
                    "{err}"
                );
            }
        });
    }
}

#[test]
fn test_follower_controller_new_follower_controller_fails_when_database_open_fails() {
    simulate(async |env| {
        // The first operation removes the snapshots of a previous run
        env.fs.fail_at(2);
        let opened = env.shard().open(NAMESPACE, None).await;
        env.fs.stop_failing();
        let err = opened.unwrap_err();
        assert!(matches!(err, ShardError::Db(_)), "{err}");
        env.open().await.close().await.unwrap();
    });
}

/// A follower whose log can't open closes the database that it opened.
#[test]
fn test_follower_controller_new_fails_when_the_log_cant_open() {
    simulate(async |env| {
        let shards = env.wal_dir.0.join(NAMESPACE);
        std::fs::create_dir_all(&shards).unwrap();
        // A file where the directory of the shard's log goes
        std::fs::write(shards.join(format!("shard-{SHARD}")), b"").unwrap();
        let opened = env.shard().open(NAMESPACE, None).await;
        let err = opened.unwrap_err();
        assert!(matches!(err, ShardError::Log(_)), "{err}");
        // The database is closed: it opens again
        env.open_db().await.close().await.unwrap();
    });
}
