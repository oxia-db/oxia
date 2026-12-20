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
use std::time::Duration;

use buffa::{Message, MessageView};
use oxia_proto::proto::{ControlRequest, RecordChecksumRequest};
use oxia_proto::replication::{Append, NewTermOptions};
use roble::Disk;

use std::cell::OnceCell;
use std::rc::Rc;

use oxia_common::compare::Encoder;
use oxia_common::constant::ProtocolError;
use oxia_common::crc::Checksum;
use oxia_common::rpc::grpc::{Code, Status};
use oxia_proto::replication::{
    Feature, GetStatusResponse, KeySortingType, NewTermOptionsView, ServingStatus,
};
use roble::Fs;

use super::super::database::DbProvider;
use super::super::error::FollowerError;
use super::super::follower_controller::FollowerController;
use super::fixtures::*;
use crate::controller::statemachine::tests::{control_entry, write_entry};
use crate::db::kvstore::tests::kv_metric;
use crate::db::read_checkpoint;
use crate::db::tests::{put, puts};
use crate::db::{DbError, INVALID_TERM, TermOptions};
use crate::wal::{CommitOffsetProvider, INVALID_OFFSET};

#[test]
fn test_follower_restore_commit_offset() {
    simulate(async |env| {
        let db = env.open_db().await;
        let entry = write_entry(9, puts(vec![put("xx", "")]));
        apply(&db, &entry).await;
        db.update_term(6, &TermOptions::default(), 0).await.unwrap();
        db.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 6);
        assert_eq!(fc.commit_offset(), 9);
        assert_eq!(get_status(&fc).unwrap().head_offset, 9);
        let res = new_term(&fc, 7).await.unwrap();
        assert_eq!(head(&res), (INVALID_TERM, 9));
        assert_eq!(res.commit_offset, Some(9));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_delete_shard() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);

        delete(&fc, 1).await.unwrap();
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));
        fc.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        assert_eq!(fc.wal.last_offset(), INVALID_OFFSET);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_delete_shard_wrong_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 2).await.unwrap();
        let err = delete(&fc, 1).await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 1,
                    current: 2
                }
            ),
            "{err}"
        );
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_closed() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.term(), INVALID_TERM);
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        assert!(format!("{fc:?}").starts_with("FollowerController {"));
        fc.close().await.unwrap();

        let err = new_term(&fc, 2).await.unwrap_err();
        assert!(matches!(err, FollowerError::Closed), "{err}");
        assert_eq!(err.to_string(), "oxia: resource conflict");
        let err = truncate(&fc, 2, 2, 1).await.unwrap_err();
        assert!(matches!(err, FollowerError::Closed), "{err}");
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_get_status() {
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
        env.eventually(|| get_status(&fc).unwrap().commit_offset == 1)
            .await;
        let res = get_status(&fc).unwrap();
        assert_eq!(
            res,
            GetStatusResponse {
                term: 2,
                status: ServingStatus::FOLLOWER.into(),
                head_offset: 2,
                commit_offset: 1,
                ..GetStatusResponse::default()
            }
        );
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    });
}

#[test]
fn test_follower_invalid_namespace_does_not_escape_data_dir() {
    simulate(async |env| {
        let err = FollowerController::new(
            Rc::clone(&env.kv),
            &env.wal,
            env.runtime.clone(),
            "../escaped-ns",
            7,
            None,
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("invalid path traversal sequence"),
            "{err}"
        );
        assert!(
            env.fs
                .durable(Path::new("escaped-ns/shard-7/oxia-key-encoding-format"))
                .is_none()
        );
    });
}

#[test]
fn test_follower_closes_database_on_wal_failure() {
    for with_records in [false, true] {
        for n in 1..=60 {
            simulate(async move |env| {
                if with_records {
                    env.follower_with_records().await.close().await.unwrap();
                } else {
                    env.open().await.close().await.unwrap();
                }
                env.fs.fail_at(n);
                let opened = FollowerController::new(
                    Rc::clone(&env.kv),
                    &env.wal,
                    env.runtime.clone(),
                    NAMESPACE,
                    SHARD,
                    None,
                )
                .await;
                env.fs.stop_failing();
                match opened {
                    Ok(fc) => fc.close().await.unwrap(),
                    Err(_) => env.open().await.close().await.unwrap(),
                }
            });
        }
    }
}

#[test]
fn test_follower_controller_new_follower_controller_opens_database_with_term_key_sorting() {
    for (key_sorting, encoder) in [
        (KeySortingType::NATURAL, Encoder::Natural),
        (KeySortingType::HIERARCHICAL, Encoder::Hierarchical),
        (KeySortingType::UNKNOWN, Encoder::Hierarchical),
    ] {
        simulate(async move |env| {
            let options = NewTermOptions {
                key_sorting: key_sorting.into(),
                ..NewTermOptions::default()
            };
            let bytes = options.encode_to_vec();
            let view = NewTermOptionsView::decode_view(&bytes).unwrap();
            let fc = FollowerController::new(
                Rc::clone(&env.kv),
                &env.wal,
                env.runtime.clone(),
                NAMESPACE,
                SHARD,
                Some(&view),
            )
            .await
            .unwrap();
            assert_eq!(fc.db().unwrap().encoder(), encoder);
            fc.close().await.unwrap();
        });
    }
}

#[test]
fn test_follower_controller_new_follower_controller_fails_on_corrupt_state() {
    for key in [&b"__oxia/term"[..], b"__oxia/commit-offset"] {
        simulate(async |env| {
            let kv = env.kv.new_kv(NAMESPACE, SHARD, None).await.unwrap();
            let mut batch = kv.write_batch();
            batch.put(key, &[0xff, 0xff]).unwrap();
            batch.commit().await.unwrap();
            kv.close().await.unwrap();

            let err = FollowerController::new(
                Rc::clone(&env.kv),
                &env.wal,
                env.runtime.clone(),
                NAMESPACE,
                SHARD,
                None,
            )
            .await
            .unwrap_err();
            assert!(matches!(err, FollowerError::Db(_)), "{err}");

            let kv = env.kv.new_kv(NAMESPACE, SHARD, None).await.unwrap();
            kv.close().await.unwrap();
        });
    }
}

#[test]
fn test_follower_controller_flush_database_fails_while_busy() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let provider = DbProvider {
            commit_offset: Rc::clone(&fc.commit_offset),
            controller: Rc::new(OnceCell::from(Rc::downgrade(&fc))),
        };
        {
            let _lock = fc.rw_mutex.write().await;
            let err = provider.flush_database().await.unwrap_err();
            assert_eq!(
                err.to_string(),
                "the follower is busy: oxia: resource conflict"
            );
        }
        provider.flush_database().await.unwrap();
        assert_eq!(provider.commit_offset(), INVALID_OFFSET);
        fc.close().await.unwrap();
        provider.flush_database().await.unwrap_err();
        drop(fc);
        provider.flush_database().await.unwrap();
    });
}

#[test]
fn test_follower_controller_rejects_requests_once_closed() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        fc.close().await.unwrap();

        let stream = env.append_entries(&fc, 1);
        assert!(matches!(stream.end().await, Err(FollowerError::Closed)));
        let (err, status) = env.install_snapshot_with_status(&fc, &[]).await;
        assert!(matches!(err, Err(FollowerError::Closed)), "{err:?}");
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert!(matches!(get_status(&fc), Err(FollowerError::Closed)));
        assert!(matches!(delete(&fc, 1).await, Err(FollowerError::Closed)));
    });
}

#[test]
fn test_follower_controller_rejects_requests_closed_while_waiting_for_the_lock() {
    for call in 0..4 {
        simulate(async move |env| {
            let fc = env.open().await;
            new_term(&fc, 1).await.unwrap();
            let lock = fc.rw_mutex.read().await;
            let result = {
                let fc = Rc::clone(&fc);
                let (_caller, end) =
                    env.open_stream(if call == 3 { SEND_SNAPSHOT } else { REPLICATE }, 1);
                env.runtime.spawn(async move {
                    match call {
                        0 => fc.append_entries(end, 1).await,
                        1 => new_term(&fc, 2).await.map(|_| ()),
                        2 => truncate(&fc, 1, 1, 0).await.map(|_| ()),
                        _ => fc.install_snapshot(end).await,
                    }
                })
            };
            env.runtime.sleep(Duration::from_millis(1)).await;
            let close = {
                let fc = Rc::clone(&fc);
                env.runtime.spawn(async move { fc.close().await })
            };
            env.eventually(|| fc.closed.get()).await;
            drop(lock);
            assert!(matches!(result.await, Err(FollowerError::Closed)));
            close.await.unwrap();
        });
    }
}

#[test]
fn test_follower_controller_delete_and_close_fail_when_the_files_fail() {
    dst_test(|runtime| async move {
        for delete_shard in [true, false] {
            let mut failures = 0;
            for n in 1.. {
                let failed = {
                    let env = Env::sim(runtime.clone());
                    let fc = env.replicating_follower().await;
                    append(&fc, 1, 0..1).await;
                    env.fs.fail_at(n);
                    let result = if delete_shard {
                        delete(&fc, 1).await.map(|_| ())
                    } else {
                        fc.close().await
                    };
                    env.fs.stop_failing();
                    result.err()
                };
                match failed {
                    Some(err) if delete_shard => {
                        assert!(
                            err.to_string().starts_with("delete follower failed: "),
                            "{err}"
                        );
                        failures += 1;
                    }
                    Some(_) => failures += 1,
                    None => break,
                }
            }
            assert!(failures > 0);
        }
    });
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
fn test_follower_reports_its_checksums() {
    simulate(async |env| {
        let namespace = "follower-checksums";
        let fc = env.open_in(namespace).await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, 1, INVALID_OFFSET).await.unwrap();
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
        env.eventually(|| fc.commit_offset() == 1).await;

        let mut reader = fc.wal.reader(0).unwrap();
        let mut buf = Vec::new();
        let entry_crc = reader.read_next(&mut buf).await.unwrap().payload_crc;
        assert_eq!(
            kv_metric("oxia_dataserver_db_checksum_count", namespace),
            Some(f64::from(fc.checksum().0))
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
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    });
}

#[test]
fn test_follower_controller_reports_the_features_and_the_checksum_of_the_database() {
    simulate(async |env| {
        let fc = env.open().await;
        assert!(!fc.is_feature_enabled(Feature::FEATURE_DB_CHECKSUM));
        assert_eq!(fc.checksum(), Checksum(0));
        fc.close().await.unwrap();
        assert!(!fc.is_feature_enabled(Feature::FEATURE_DB_CHECKSUM));
        assert_eq!(fc.checksum(), Checksum(0));
    });
}

#[test]
fn test_follower_controller_checkpoint_reads_the_database() {
    simulate(async |env| {
        let fc = env.open().await;

        let checkpoint = fc.checkpoint().await.unwrap();
        let read = read_checkpoint(env.kv.env(), checkpoint.snapshot.base_path()).await;
        assert_eq!(read.unwrap(), (INVALID_OFFSET, INVALID_TERM));
        checkpoint.snapshot.close().await.unwrap();

        new_term(&fc, 4).await.unwrap();
        let checkpoint = fc.checkpoint().await.unwrap();
        let read = read_checkpoint(env.kv.env(), checkpoint.snapshot.base_path()).await;
        assert_eq!(read.unwrap().1, 4, "the term is recorded in the database");
        checkpoint.snapshot.close().await.unwrap();

        let dir = fc
            .with_database(checkpoint.generation, async |dir: &Path| dir.to_owned())
            .await
            .unwrap();
        assert_eq!(dir, env.kv.database_dir(NAMESPACE, SHARD));
        let err = fc
            .with_database(checkpoint.generation + 1, async |_: &Path| {})
            .await
            .unwrap_err();
        assert!(matches!(err, FollowerError::DatabaseReplaced), "{err}");
        assert_eq!(Status::from(err).code(), Code::Unknown);

        fc.close().await.unwrap();
        let err = fc.checkpoint().await.unwrap_err();
        assert!(matches!(err, FollowerError::ResourceUnavailable), "{err}");
        let err = fc
            .with_database(checkpoint.generation, async |_: &Path| {})
            .await
            .unwrap_err();
        assert!(matches!(err, FollowerError::ResourceUnavailable), "{err}");
        assert_eq!(
            ProtocolError::from_status(&Status::from(err)),
            Some(ProtocolError::ResourceUnavailable)
        );
    });
}

#[test]
fn test_follower_controller_checkpoint_returns_snapshot_error() {
    simulate(async |env| {
        let fc = env.open().await;
        let path = format!("data/snapshots/shard-{SHARD}/snapshot-1/a");
        env.fs
            .create(Path::new(&path))
            .await
            .unwrap()
            .close()
            .await
            .unwrap();

        let err = fc.checkpoint().await.unwrap_err();
        assert!(
            matches!(err, FollowerError::Db(DbError::SnapshotExists { .. })),
            "{err}"
        );
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_new_follower_controller_applies_new_term_options() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        fc.close().await.unwrap();

        let bytes = NewTermOptions {
            enable_notifications: false,
            ..NewTermOptions::default()
        }
        .encode_to_vec();
        let options = NewTermOptionsView::decode_view(&bytes).unwrap();
        let fc = FollowerController::new(
            Rc::clone(&env.kv),
            &env.wal,
            env.runtime.clone(),
            NAMESPACE,
            SHARD,
            Some(&options),
        )
        .await
        .unwrap();
        assert_eq!(fc.term(), 1);
        assert_eq!(fc.status(), ServingStatus::FENCED);
        let mut reader = fc.db().unwrap().notifications_reader(0);
        let read = reader.wait().await;
        assert!(
            matches!(read, Err(DbError::NotificationsDisabled)),
            "{read:?}"
        );
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_new_follower_controller_fails_when_database_open_fails() {
    simulate(async |env| {
        env.fs.fail_at(1);
        let opened = FollowerController::new(
            Rc::clone(&env.kv),
            &env.wal,
            env.runtime.clone(),
            NAMESPACE,
            SHARD,
            None,
        )
        .await;
        env.fs.stop_failing();
        let err = opened.unwrap_err();
        assert!(matches!(err, FollowerError::Db(_)), "{err}");
        env.open().await.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_close_reports_wal_close_error() {
    simulate(async move |env| {
        let logs = capture_logs();
        let fc = env.replicating_follower().await;
        append(&fc, 1, 0..1).await;
        env.fs.fail_at(1);
        let err = fc.close().await.unwrap_err();
        env.fs.stop_failing();
        assert!(matches!(err, FollowerError::Wal(_)), "{err}");
        fc.close().await.unwrap();
        let logs = logs.lines("follower_controller");
        let closed = |line: &&String| line.contains("Follower controller closed");
        assert!(
            logs.iter()
                .filter(closed)
                .all(|line| line.contains("Follower controller closed with error")),
            "{logs:#?}"
        );
        assert_eq!(logs.iter().filter(closed).count(), 1, "{logs:#?}");
    });
}

#[test]
fn test_follower_controller_delete_fails_when_close_fails() {
    simulate(async |env| {
        let fc = env.replicating_follower().await;
        append(&fc, 1, 0..1).await;
        env.fs.fail_at(1);
        let err = delete(&fc, 1).await.unwrap_err();
        env.fs.stop_failing();
        assert!(
            matches!(
                &err,
                FollowerError::Unavailable { context, source }
                    if context == "delete follower failed" && matches!(**source, FollowerError::Wal(_))
            ),
            "{err}"
        );
    });
}
