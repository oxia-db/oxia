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

use crate::log::tests::entry_at;
use oxia_rt::spawn;
use std::path::Path;
use std::time::Duration;

use oxia_proto::proto::{ControlRequest, RecordChecksumRequest};
use oxia_proto::replication::Append;

use crate::{NewTermConfig, Role, ShardReplication, ShardStatus};
use oxia_crc::Checksum;
use oxia_error::Code;
use oxia_key::compare::Encoder;
use oxia_proto::replication::Feature;
use roble::sim::SimFs;

use super::fixtures::*;
use crate::error::ShardError;
use crate::state::ShardStateInner;
use crate::tests::files::close_files;
use buffa::Message;
use oxia_ds_db::kvstore::tests::kv_metric;
use oxia_ds_db::tests::{
    control_entry, put, put_raw, puts, record_term, stored_checksum, write_entry,
};
use oxia_ds_db::{Database, DatabaseReader, DbError, INVALID_OFFSET, INVALID_TERM, TermConfig};
use oxia_stream::LocalClient;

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

/// The handle of a follower on the database, that of its apply, goes with its state. The stream of
/// its leader, which writes to the log, has none. Not in the Go tests.
#[compio::test]
async fn test_follower_stop_drops_its_handles_on_the_database() {
    simulate(async |env| {
        let (shard, files) = env.open_files().await;
        shard.begin(files);
        new_term(&shard, 1).await.unwrap();
        let (leader, requests, replies) = LocalClient::open(AHEAD);
        let started = shard.append_entries(1, None, requests, replies).await;
        let ended = started.unwrap();
        let append = add_request(1, 0, &[("a", "0")], 0);
        leader.send(append.encode_to_vec()).await;
        assert!(leader.next().await.is_some(), "no ack");
        let state = shard.state(None).await.unwrap();
        assert!(matches!(&*state, ShardStateInner::Follower(f) if f.is_streaming()));
        let db = format!("{:?}", shard.db().await.unwrap());
        assert_eq!(db, "DbReader { handles: 3, .. }", "with this one");

        let (log, db, _) = shard.close_state().await;
        assert_eq!(format!("{:?}", db.reader()), "DbReader { handles: 1, .. }");
        assert_eq!(log.last_offset(), 0);
        assert!(matches!(ended.await, Ok(Err(ShardError::StreamEnded))));
        close_files(log, db).await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_delete_shard() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);

        delete(&fc, 1).await.unwrap();
        assert!(matches!(stream.join().await, Err(ShardError::StreamEnded)));
        fc.close().await;

        let fc = env.open().await;
        assert_eq!(fc.settled_role().await, Role::NotMember);
        assert_eq!(fc.log().await.last_offset(), INVALID_OFFSET);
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
async fn test_follower_controller_closed() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.term().await, INVALID_TERM);
        assert_eq!(fc.settled_role().await, Role::NotMember);
        fc.close().await;

        let err = new_term(&fc, 2).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        assert_eq!(err.to_string(), "oxia: resource unavailable");
        let err = truncate(&fc, 2, 1).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_get_status() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 2).await.unwrap();
        let stream = env.append_entries(&fc, 2);
        stream
            .add_request(add_request(2, 0, &[("a", "0"), ("b", "1")], INVALID_OFFSET))
            .await;
        stream
            .add_request(add_request(2, 1, &[("a", "0"), ("b", "1")], 0))
            .await;
        stream
            .add_request(add_request(2, 2, &[("a", "0"), ("b", "1")], 1))
            .await;
        for offset in 0..3 {
            assert_eq!(stream.get_response().await, offset);
        }
        env.eventually(async || get_status(&fc).await.unwrap().commit_offset == 1)
            .await;
        let res = get_status(&fc).await.unwrap();
        assert_eq!(
            res,
            ShardStatus {
                term: 2,
                role: Role::Follower,
                head_offset: 2,
                commit_offset: 1,
                stats: None,
                term_features: None,
            }
        );
        fc.close().await;
        stream.join().await.unwrap_err();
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
async fn test_follower_closes_database_on_wal_failure() {
    for with_records in [false, true] {
        for n in 1..=60 {
            simulate(async move |env| {
                if with_records {
                    env.follower_with_records().await.close().await;
                } else {
                    env.open().await.close().await;
                }
                env.fs.fail_at(n);
                let fc = env.shard();
                let opened = fc.open(None).await;
                env.fs.stop_failing();
                match opened {
                    Ok(_) => fc.close().await,
                    Err(_) => env.open().await.close().await,
                }
            })
            .await;
        }
    }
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
async fn test_follower_controller_rejects_requests_once_closed() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        fc.close().await;

        let stream = env.append_entries(&fc, 1);
        assert!(matches!(stream.end().await, Err(ShardError::Closed)));
        let err = env.install_snapshot(&fc, &[]).await;
        let err = err.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err:?}");
        assert_eq!(err.status().code(), Code::Unavailable);
        assert!(matches!(get_status(&fc).await, Err(ShardError::Closed)));
        assert!(matches!(delete(&fc, 1).await, Err(ShardError::Closed)));
    })
    .await;
}

/// The calls that wait for a change, as Go's do for the lock, are refused once it has ended, if the shard
/// closes meanwhile: here a new term that converts the database waits for whoever uses it.
#[compio::test]
async fn test_follower_controller_rejects_requests_closed_while_waiting_for_the_lock() {
    for call in 0..4 {
        simulate(async move |env| {
            let fc = env.open().await;
            new_term(&fc, 1).await.unwrap();
            let using = fc.db().await.unwrap();
            let converting = {
                let fc = fc.clone();
                spawn(async move { new_term_with(&fc, 1, &natural()).await })
            };
            oxia_rt::sleep(Duration::from_millis(1)).await;
            let result = {
                let fc = fc.clone();
                let (_caller, requests, replies) = LocalClient::open(AHEAD);
                spawn(async move {
                    match call {
                        0 => fc.append_until_end(1, None, requests, replies).await,
                        1 => new_term(&fc, 2).await.map(drop),
                        2 => truncate(&fc, 1, 0).await.map(drop),
                        _ => install(&fc, 1, None, requests).await.map(drop),
                    }
                })
            };
            oxia_rt::sleep(Duration::from_millis(1)).await;
            let close = {
                let fc = fc.clone();
                spawn(async move { fc.close().await })
            };
            oxia_rt::sleep(Duration::from_millis(1)).await;
            drop(using);
            converting.await.unwrap().unwrap();
            assert!(matches!(result.await.unwrap(), Err(ShardError::Closed)));
            close.await.unwrap();
        })
        .await;
    }
}

#[compio::test]
async fn test_follower_reports_its_checksums() {
    simulate(async |env| {
        let namespace = "follower-checksums";
        let fc = env.open_in(namespace).await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, INVALID_OFFSET).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);
        let request = ControlRequest {
            value: RecordChecksumRequest::default().into(),
            ..ControlRequest::default()
        };
        let append = Append {
            term: 1,
            entry: control_entry(1, request).into(),
            commit_offset: 0,
            ..Append::default()
        };
        stream.add_request(append).await;
        assert_eq!(stream.get_response().await, 1);
        stream.add_request(advertisement(1)).await;
        env.eventually(async || fc.applied_offset().await == 1)
            .await;

        let read = entry_at(&fc.wal().await, 1).await;
        let entry_crc = read.meta().checksum.unwrap();
        let checksum = stored_checksum(&fc.db().await.unwrap()).await;
        assert_eq!(
            kv_metric("oxia_dataserver_db_checksum_count", namespace),
            Some(f64::from(checksum.0))
        );
        assert_eq!(
            kv_metric("oxia_dataserver_wal_checksum_count", namespace),
            Some(f64::from(entry_crc))
        );
        let appends = kv_metric(
            "oxia_server_follower_write_latency_seconds_count",
            namespace,
        );
        assert_eq!(appends, Some(3.0));
        fc.close().await;
        stream.join().await.unwrap_err();
    })
    .await;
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

/// A follower whose log can't be removed fails its delete. It fails the install of a snapshot too,
/// which is in its place by then: it opens with it once the log can go, and not before.
#[compio::test]
async fn test_follower_controller_delete_fails_when_the_log_cant_be_removed() {
    use std::os::unix::fs::PermissionsExt;

    simulate(async |env| {
        let fc = env.replicating_follower().await;
        append(&fc, 1, 0..1).await;
        let shards = env.wal_dir.0.join(NAMESPACE);
        let read_only = std::fs::Permissions::from_mode(0o555);
        std::fs::set_permissions(&shards, read_only).unwrap();

        let chunks = env.snapshot_chunks(1).await;
        let err = delete(&fc, 1).await.unwrap_err();
        assert!(err.to_string().starts_with("delete shard failed"), "{err}");
        let err = env.install_snapshot(&fc, &chunks).await.unwrap_err();
        assert!(err.to_string().contains("failed to delete WAL"), "{err}");
        let err = new_term(&fc, 2).await.unwrap_err();
        assert!(err.to_string().contains("failed to delete WAL"), "{err}");

        let writable = std::fs::Permissions::from_mode(0o755);
        std::fs::set_permissions(&shards, writable).unwrap();
        let fenced = new_term(&fc, 2).await.unwrap();
        assert_eq!(head(&fenced), (INVALID_TERM, 99));
        // The deletion that failed ended the snapshots of then, not those of now
        let chunks = env.snapshot_chunks(2).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        fc.close().await;
    })
    .await;
}

/// A follower whose log can't be removed keeps its database, which alone has the entries before the
/// log: those of a snapshot here, or those that the log trimmed. Without it, the follower would
/// acknowledge the entries of its next leader, and never apply one.
#[compio::test]
async fn test_follower_controller_delete_keeps_the_database_when_the_log_cant_be_removed() {
    use std::os::unix::fs::PermissionsExt;

    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let chunks = env.snapshot_chunks(1).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        append(&fc, 1, 100..101).await;

        let shards = env.wal_dir.0.join(NAMESPACE);
        let read_only = std::fs::Permissions::from_mode(0o555);
        std::fs::set_permissions(&shards, read_only).unwrap();
        let err = delete(&fc, 1).await.unwrap_err();
        assert!(err.to_string().starts_with("delete shard failed"), "{err}");
        let writable = std::fs::Permissions::from_mode(0o755);
        std::fs::set_permissions(&shards, writable).unwrap();

        let fenced = new_term(&fc, 2).await.unwrap();
        assert_eq!((head(&fenced), fenced.commit_offset), ((1, 100), 99));
        let stream = env.append_entries(&fc, 2);
        stream
            .add_request(add_request(2, 101, &[("a", "101")], 100))
            .await;
        assert_eq!(stream.get_response().await, 101);
        env.eventually(async || fc.applied_offset().await == 100)
            .await;
        stream.end().await.unwrap();
        delete(&fc, 2).await.unwrap();
    })
    .await;
}
