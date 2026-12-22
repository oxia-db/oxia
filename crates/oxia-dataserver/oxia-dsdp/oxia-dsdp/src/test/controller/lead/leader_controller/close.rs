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

//! The tests of the close of the shard, its deletion and its checkpoints.

use oxia_proto::io::oxia::proto::v1::Status;
use roble::Disk;
use std::path::Path;

use oxia_db::read_checkpoint;

use super::fixtures::{NAMESPACE, SHARD, for_each_failing_op, simulate};
use super::requests::{become_leader, delete_shard, get, new_term, write};
use crate::controller::lead::leader_controller::error::LeaderError;
use crate::controller::term::Role;
use oxia_db::{DbError, INVALID_TERM};
use oxia_key::compare::Encoder;
use oxia_proto::replication::Feature;
use oxia_wal::INVALID_OFFSET;
use roble::Fs;
use std::rc::Rc;

/// A database that another holder keeps is left open by the close, for its
/// holder to close.
#[test]
fn test_leader_controller_close_leaves_a_database_held_elsewhere() {
    simulate(async |env| {
        let lc = env.open().await;
        let db = lc.db().unwrap();
        lc.close().await.unwrap();
        lc.close().await.unwrap();
        Rc::into_inner(db).unwrap().close().await.unwrap();
    });
}

/// A closed leader rejects the calls of the election, as Go's
/// `ErrResourceUnavailable`.
#[test]
fn test_leader_controller_new_term_and_become_leader_fail_when_closed() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.close().await.unwrap();
        assert_eq!(lc.role(), Role::NotMember);
        let err = new_term(&lc, 2).await.unwrap_err();
        assert!(matches!(err, LeaderError::Closed), "{err}");
        assert_eq!(err.to_string(), "oxia: resource unavailable");
        let err = become_leader(&lc, 1, 1, &[]).await.unwrap_err();
        assert!(matches!(err, LeaderError::Closed), "{err}");
        let err = write(&lc, "a").await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
    });
}

/// The deletion of the shard removes its log and its database: a leader opened
/// again starts from nothing.
#[test]
fn test_leader_controller_delete_shard() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        delete_shard(&lc, 1).await.unwrap();
        assert_eq!(lc.role(), Role::NotMember);
        let err = delete_shard(&lc, 1).await.unwrap_err();
        assert!(matches!(err, LeaderError::Closed), "{err}");

        let lc = env.open().await;
        assert_eq!(lc.term(), INVALID_TERM);
        assert_eq!(lc.wal.last_offset(), INVALID_OFFSET);
        assert_eq!(
            get(&lc.db().unwrap(), "a").await.status,
            Status::KEY_NOT_FOUND
        );
        lc.close().await.unwrap();
    });
}

/// The deletion of a term before the shard's closes it, and keeps its data.
#[test]
fn test_leader_controller_delete_shard_of_an_earlier_term() {
    simulate(async |env| {
        let lc = env.leader(2).await;
        write(&lc, "a").await.unwrap();
        let err = delete_shard(&lc, 1).await.unwrap_err();
        assert!(
            matches!(
                err,
                LeaderError::InvalidTerm {
                    term: 1,
                    current: 2
                }
            ),
            "{err}"
        );
        assert_eq!(lc.role(), Role::NotMember);
        let err = new_term(&lc, 3).await.unwrap_err();
        assert!(matches!(err, LeaderError::Closed), "{err}");

        let lc = env.open().await;
        assert_eq!(lc.term(), 2);
        assert_eq!(get(&lc.db().unwrap(), "a").await.status, Status::OK);
        lc.close().await.unwrap();
    });
}

/// The deletion fails when the removal of the database fails, after the log is
/// gone. Not in the Go tests.
#[test]
fn test_leader_controller_delete_shard_fails_when_the_database_fails() {
    let mut failed = 0;
    for n in 1..=20 {
        simulate(async |env| {
            let lc = env.leader(1).await;
            write(&lc, "a").await.unwrap();
            env.fs.fail_at(n);
            if delete_shard(&lc, 1).await.is_err() {
                failed += 1;
            }
            env.fs.stop_failing();
        });
    }
    assert!(failed > 0);
}

#[test]
fn test_leader_controller_delete_shard_fails_when_the_wal_fails() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        env.set_wal_read_only(true);
        let result = delete_shard(&lc, 1).await;
        env.set_wal_read_only(false);
        assert_eq!(lc.role(), Role::NotMember);
        assert!(matches!(result, Err(LeaderError::Wal(_))), "{result:?}");
    });
}

#[test]
fn test_leader_controller_checkpoint_holds_the_commit_offset_and_term() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        for _ in 0..3 {
            write(&lc, "k").await.unwrap();
        }

        let checkpoint = lc.checkpoint().await.unwrap();
        let read = read_checkpoint(env.kv.env(), checkpoint.snapshot.base_path()).await;
        assert_eq!(read.unwrap(), (2, 2));
        checkpoint.snapshot.close().await.unwrap();

        let dir = lc
            .with_database(checkpoint.generation, async |dir: &Path| dir.to_owned())
            .await
            .unwrap();
        assert_eq!(dir, env.kv.database_dir(NAMESPACE, SHARD));
        let err = lc
            .with_database(checkpoint.generation + 1, async |_: &Path| {})
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::DatabaseReplaced), "{err}");

        lc.close().await.unwrap();
        let err = lc.checkpoint().await.unwrap_err();
        assert!(matches!(err, LeaderError::Closed), "{err}");
        let err = lc
            .with_database(checkpoint.generation, async |_: &Path| {})
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::Closed), "{err}");
    });
}

#[test]
fn test_leader_controller_checkpoint_returns_snapshot_error() {
    simulate(async |env| {
        let lc = env.open().await;
        let path = format!("data/snapshots/shard-{SHARD}/snapshot-1/a");
        env.fs
            .create(Path::new(&path))
            .await
            .unwrap()
            .close()
            .await
            .unwrap();

        let err = lc.checkpoint().await.unwrap_err();
        assert!(
            matches!(err, LeaderError::Db(DbError::SnapshotExists { .. })),
            "{err}"
        );
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_closed() {
    simulate(async |env| {
        let lc = env.open().await;
        assert_eq!(lc.term(), INVALID_TERM);
        assert_eq!(lc.role(), Role::NotMember);
        lc.close().await.unwrap();

        let err = new_term(&lc, 2).await.unwrap_err();
        assert!(matches!(err, LeaderError::Closed), "{err}");
        let err = become_leader(&lc, 2, 1, &[]).await.unwrap_err();
        assert!(matches!(err, LeaderError::Closed), "{err}");
    });
}

#[test]
fn test_new_leader_controller_fails_when_the_database_or_the_log_fail() {
    let (mut db_errors, mut wal_errors) = (0, 0);
    for_each_failing_op(|n| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            write(&lc, "a").await.unwrap();
            lc.close().await.unwrap();

            let (opened, failed) = env.failing_at(n, async || env.try_open().await).await;
            match opened {
                Ok(lc) => {
                    if lc.close().await.is_err() {
                        db_errors += 1;
                    }
                }
                Err(LeaderError::Db(_)) => db_errors += 1,
                Err(LeaderError::Wal(_)) => wal_errors += 1,
                Err(err) => panic!("{err}"),
            }
            let lc = env.open().await;
            assert_eq!(lc.term(), 1);
            lc.close().await.unwrap();
            failed
        })
    });
    assert!(db_errors > 0);
    assert_eq!(wal_errors, 0);
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        lc.close().await.unwrap();
        env.block_wal();
        let opened = env.try_open().await;
        env.unblock_wal();
        assert!(
            matches!(opened, Err(LeaderError::Wal(_))),
            "{:?}",
            opened.err()
        );
        let lc = env.open().await;
        assert_eq!(lc.term(), 1);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_is_feature_enabled_after_close() {
    simulate(async |env| {
        let lc = env
            .leader_with(Encoder::Hierarchical, &[Feature::FEATURE_DB_CHECKSUM])
            .await;
        env.eventually(|| lc.is_feature_enabled(Feature::FEATURE_DB_CHECKSUM))
            .await;
        lc.close().await.unwrap();
        assert!(!lc.is_feature_enabled(Feature::FEATURE_DB_CHECKSUM));
    });
}
