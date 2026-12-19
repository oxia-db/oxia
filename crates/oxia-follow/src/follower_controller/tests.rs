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

#![cfg_attr(not(test), allow(dead_code, unused_imports))]
// Test code, which the `test-util` feature builds outside `cfg(test)` too.
#![allow(
    clippy::must_use_candidate,
    clippy::unwrap_used,
    clippy::wildcard_imports
)]
#![allow(missing_docs)]

use std::path::Path;
use std::time::Duration;

use buffa::{Message, MessageView};
use bytes::Bytes;
use http::HeaderMap;
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, GetRequestView, GetResponse, KeyComparisonType, ListRequest, PutRequest,
    WriteRequest, WriteResponse,
};
use oxia_proto::proto::{ControlRequest, RecordChecksumRequest};
use oxia_proto::replication::{
    Ack, Append, DeleteShardRequest, GetStatusRequest, LogEntry, LogEntryView, NewTermOptions,
    NewTermRequest, SnapshotChunk, TruncateRequest,
};
use oxia_runtime::{JoinHandle, Simulation};
use roble::sim::SimFs;
use roble::{Access, Disk, ReadBuf};

use super::*;
use crate::appended_entries::MAX_APPENDED_ENTRIES;
use oxia_db::kvstore::tests::{FaultFs, Op, TempDir, kv_metric};
use oxia_db::kvstore::{Comparison, Factory, FactoryOptions, GetBuf, IteratorOpts, StoreEnv};
use oxia_db::tests::{delete_range, list, put, puts};
use oxia_db::{NoOpCallback, read_checkpoint};
use oxia_lead::leader_controller::LeaderController;
use oxia_lead::leader_controller::tests::{become_leader, new_term as leader_new_term};
use oxia_router::inbox::{Inbox, ToCore, inbox};
use oxia_router::method::{Port, find};
use oxia_router::stream::{CallerEnd, CoreId, Open, Streams, ToCaller, credit_of};
use oxia_rpc_provider::tests::FakeReplicationRpc;
use oxia_statemachine::apply_log_entry;
use oxia_statemachine::tests::{control_entry, write_entry};

const NAMESPACE: &str = "default";
const SHARD: i64 = 0;
const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";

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
fn test_follower_new_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);

        let err = new_term(&fc, 0).await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 0,
                    current: 1
                }
            ),
            "{err}"
        );
        assert_eq!(err.to_string(), "oxia: invalid term");
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);

        new_term(&fc, 1).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);

        new_term(&fc, 3).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 3);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_new_term_returns_the_head_of_the_log() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        append(&fc, 1, 0..3).await;
        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(head(&res), (1, 2));
        assert_eq!(res.commit_offset, Some(INVALID_OFFSET));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_truncate_after_restart() {
    simulate(async |env| {
        let fc = env.open().await;
        let err = truncate(&fc, 1, 0, 0).await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidStatus {
                    status: ServingStatus::NOT_MEMBER
                }
            ),
            "{err}"
        );
        assert_eq!(err.to_string(), "oxia: invalid status");
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        new_term(&fc, 2).await.unwrap();
        fc.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::FENCED);
        let tr = truncate(&fc, 2, -1, -1).await.unwrap();
        assert_eq!((tr.head_entry_id.term, tr.head_entry_id.offset), (2, -1));
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_persistent_term() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        assert_eq!(fc.term(), INVALID_TERM);
        let fence_res = new_term(&fc, 4).await.unwrap();
        assert_eq!(head(&fence_res), (INVALID_TERM, INVALID_OFFSET));
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 4);
        fc.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 4);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_reject_truncate_invalid_term() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        let fence_res = new_term(&fc, 5).await.unwrap();
        assert_eq!(head(&fence_res), (INVALID_TERM, INVALID_OFFSET));
        for term in [4, 6] {
            let err = truncate(&fc, term, 1, 0).await.unwrap_err();
            assert!(matches!(err, FollowerError::InvalidTerm { .. }), "{err}");
            assert_eq!(fc.status(), ServingStatus::FENCED);
            assert_eq!(fc.term(), 5);
        }
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_handle_snapshot() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], 0))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        stream.end().await.unwrap();

        let chunks = env.snapshot_chunks(1).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();

        let status = get_status(&fc).unwrap();
        assert_eq!(status.status.as_known(), Some(ServingStatus::FOLLOWER));
        assert_eq!(status.term, 1);
        assert_eq!(status.head_offset, 99);
        assert_eq!(status.commit_offset, 99);

        assert_eq!(read_value(&fc, "a").await, None);
        assert_eq!(read_value(&fc, "b").await, None);
        for i in 0..100 {
            let value = read_value(&fc, &format!("key-{i}")).await;
            assert_eq!(value, Some(format!("value-{i}")));
        }
        assert_eq!(fc.wal.last_offset(), INVALID_OFFSET);
        fc.close().await.unwrap();

        let fc = env.open().await;
        let status = get_status(&fc).unwrap();
        assert_eq!(status.status.as_known(), Some(ServingStatus::FENCED));
        assert_eq!(status.term, 1);
        assert_eq!(status.head_offset, 99);
        assert_eq!(status.commit_offset, 99);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_snapshot_recovery_from_not_member() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        assert_eq!(fc.term(), INVALID_TERM);

        let chunks = env.snapshot_chunks(5).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        assert_eq!(fc.term(), 5);
        assert_eq!(fc.commit_offset(), 99);
        for i in 0..100 {
            assert!(read_value(&fc, &format!("key-{i}")).await.is_some());
        }
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_new_term_after_snapshot() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let chunks = env.snapshot_chunks(1).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(head(&res), (INVALID_TERM, 99));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_failed_snapshot_install() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let chunks = env.snapshot_chunks(1).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        let status = get_status(&fc).unwrap();
        assert_eq!((status.head_offset, status.commit_offset), (99, 99));

        let (caller, end) = env.open_stream(SEND_SNAPSHOT, 1);
        let install = {
            let fc = Rc::clone(&fc);
            env.runtime
                .spawn(async move { fc.install_snapshot(end).await })
        };
        caller.credit().await;
        caller.send(Bytes::from(chunks[0].encode_to_vec()));
        env.eventually(|| {
            let status = get_status(&fc).unwrap();
            status.head_offset == INVALID_OFFSET && status.commit_offset == INVALID_OFFSET
        })
        .await;
        drop(caller);
        let err = install.await.unwrap_err();
        assert!(matches!(err, FollowerError::Unavailable { .. }), "{err}");

        let status = get_status(&fc).unwrap();
        assert_eq!(status.head_offset, INVALID_OFFSET);
        assert_eq!(status.commit_offset, INVALID_OFFSET);
        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(head(&res), (INVALID_TERM, INVALID_OFFSET));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_handle_snapshot_with_wrong_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], 0))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        stream.end().await.unwrap();

        let chunks = env.snapshot_chunks(2).await;
        let (err, status) = env.install_snapshot_with_status(&fc, &chunks).await;
        let err = err.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 2,
                    current: 1
                }
            ),
            "{err}"
        );
        assert_eq!(status.code(), Code::FailedPrecondition);

        let request = NewTermRequest {
            term: 5,
            options: NewTermOptions {
                enable_notifications: true,
                key_sorting: KeySortingType::UNKNOWN.into(),
                ..NewTermOptions::default()
            }
            .into(),
            ..NewTermRequest::default()
        };
        new_term_with(&fc, &request).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 5);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_install_snapshot_ends_on_empty_stream() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let (result, status) = env.install_snapshot_with_status(&fc, &[]).await;
        result.unwrap();
        assert_eq!(status.code(), Code::Ok);
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_install_snapshot_rejects_an_invalid_chunk() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let (caller, end) = env.open_stream(SEND_SNAPSHOT, 1);
        let install = {
            let fc = Rc::clone(&fc);
            env.runtime
                .spawn(async move { fc.install_snapshot(end).await })
        };
        caller.credit().await;
        caller.send(Bytes::from_static(&[0xff]));
        let err = install.await.unwrap_err();
        assert!(matches!(err, FollowerError::InvalidMessage(_)), "{err}");
        assert!(
            matches!(caller.next().await, ToCaller::Close(status) if status.code() == Code::Internal)
        );
        assert_eq!(fc.status(), ServingStatus::FENCED);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_install_snapshot_recovers_from_failures() {
    let mut contexts = Vec::new();
    for with_records in [false, true] {
        for n in 1.. {
            let failed = simulate(async |env| {
                let fc = if with_records {
                    let fc = env.follower_with_records().await;
                    apply(&fc.db().unwrap(), &entry(1, 2)).await;
                    fc
                } else {
                    let fc = env.open().await;
                    new_term(&fc, 1).await.unwrap();
                    fc
                };
                let chunks = env.snapshot_chunks(1).await;
                env.fs.fail_at(n);
                let result = env.install_snapshot(&fc, &chunks).await;
                env.fs.stop_failing();
                if result.is_err() {
                    env.install_snapshot(&fc, &chunks).await.unwrap();
                    assert_eq!(fc.status(), ServingStatus::FOLLOWER);
                    assert_eq!(fc.commit_offset(), 99);
                    assert_eq!(read_value(&fc, "key-7").await.as_deref(), Some("value-7"));
                    assert_eq!(read_value(&fc, "a").await, None);
                }
                fc.close().await.unwrap();
                result.err()
            });
            match failed {
                Some(FollowerError::Unavailable { context, .. }) => contexts.push(context),
                Some(err) => panic!("{n}: {err}"),
                None => break,
            }
        }
    }
    for context in [
        "failed to close Database",
        "failed to clear WAL",
        "failed to create snapshot loader",
        "failed to add snapshot chunk",
        "failed to complete snapshot",
        "failed to initialize database",
    ] {
        assert!(
            contexts.iter().any(|c| c == context),
            "{context}: {contexts:?}"
        );
    }
}

#[test]
fn test_follower_controller_install_snapshot_fails_to_recover_database() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let kv = env.leader_kv.new_kv(NAMESPACE, SHARD, None).await.unwrap();
        let mut batch = kv.write_batch();
        batch.put(b"__oxia/term", &[0xff, 0xff]).unwrap();
        batch.commit().await.unwrap();
        kv.close().await.unwrap();
        let chunks = env.leader_chunks(1).await;

        let err = env.install_snapshot(&fc, &chunks).await.unwrap_err();
        assert!(
            matches!(&err, FollowerError::Unavailable { context, .. } if context == "failed to initialize database"),
            "{err}"
        );
        assert!(fc.db.borrow().is_none());
        delete(&fc, 1).await.unwrap();
    });
}

#[test]
fn test_follower_controller_install_snapshot_fails_when_the_leader_is_gone() {
    let mut failed = false;
    for (k, n) in (3..=8).flat_map(|k| (1..=20).map(move |n| (k, n))) {
        failed |= simulate(async |env| {
            let fc = env.open().await;
            new_term(&fc, 1).await.unwrap();
            let chunks = env.snapshot_chunks(1).await;
            let (caller, end) = env.open_stream(SEND_SNAPSHOT, 1);
            let handler = {
                let fc = Rc::clone(&fc);
                env.runtime
                    .spawn(async move { fc.install_snapshot(end).await })
            };
            for chunk in chunks {
                caller.credit().await;
                caller.send(Bytes::from(chunk.encode_to_vec()));
            }
            caller.credit().await;
            caller.half_close();
            for _ in 0..k {
                yield_now().await;
            }
            env.fs.pause_at(n);
            yield_now().await;
            drop(caller);
            let result = handler.await;
            let unanswered = matches!(
                result,
                Err(FollowerError::Unavailable { context, .. }) if context == "failed to send snapshot response"
            );
            if unanswered {
                assert_eq!(fc.commit_offset(), 99);
                assert_ne!(fc.status(), ServingStatus::FOLLOWER);
            }
            fc.close().await.unwrap();
            unanswered
        });
    }
    assert!(failed);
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
fn test_follower_new_term_rejects_unsupported_feature() {
    simulate(async |env| {
        let fc = env.open().await;
        let request = |feature: EnumValue<Feature>| NewTermRequest {
            term: 1,
            options: NewTermOptions {
                enable_notifications: true,
                features: vec![feature],
                ..NewTermOptions::default()
            }
            .into(),
            ..NewTermRequest::default()
        };
        let err = new_term_with(&fc, &request(EnumValue::from(999)))
            .await
            .unwrap_err();
        assert!(
            matches!(err, FollowerError::UnsupportedFeatures { term: 1, .. }),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "term 1 pins features [Unknown(999)] not supported by this binary: oxia: unsupported \
             features"
        );
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);

        let res = new_term_with(&fc, &request(Feature::FEATURE_DB_CHECKSUM.into()))
            .await
            .unwrap();
        assert!(res.features_enabled.is_empty());
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);
        fc.close().await.unwrap();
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
            simulate(async |env| {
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
        simulate(async |env| {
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
fn test_follower_controller_new_term_converts_database_to_term_key_sorting() {
    on_disk("follower-converts", async |env| {
        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        assert_eq!(fc.db().unwrap().encoder(), Encoder::Hierarchical);

        new_term_with(&fc, &natural_term(1)).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.db().unwrap().encoder(), Encoder::Natural);

        env.fs.fail_when(|op, _| op == Op::Lock);
        new_term(&fc, 2).await.unwrap();
        new_term_with(&fc, &natural_term(3)).await.unwrap();
        env.fs.heal();
        fc.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.term(), 3);
        assert_eq!(fc.db().unwrap().encoder(), Encoder::Natural);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_new_term_converts_database_with_records() {
    on_disk("follower-converts-records", async |env| {
        let fc = env.follower_with_records().await;

        new_term_with(&fc, &natural_term(2)).await.unwrap();
        assert_eq!(fc.db().unwrap().encoder(), Encoder::Natural);
        assert_eq!(fc.commit_offset(), 1);
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("1"));

        truncate(&fc, 2, 1, 1).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_new_term_recovers_from_failed_conversion() {
    for case in ["flush", "open"] {
        on_disk("follower-failed-conversion", async |env| {
            let dir = env.kv.database_dir(NAMESPACE, SHARD);
            let fc = env.open().await;
            if case == "flush" {
                apply(&fc.db().unwrap(), &entry(1, 0)).await;
                env.fs.fail_when(move |op, path| {
                    op == Op::Create
                        && path.parent() == Some(&dir)
                        && path.extension().is_some_and(|ext| ext == "sst")
                });
            } else {
                env.fs
                    .fail_when(move |op, path| op == Op::Lock && path.parent() != Some(&dir));
            }

            let err = new_term_with(&fc, &natural_term(2)).await.unwrap_err();
            assert!(matches!(err, FollowerError::Unavailable { .. }), "{err}");
            assert!(
                err.to_string().starts_with("database conversion failed: ")
                    && err.to_string().contains("injected"),
                "{case}: {err}"
            );
            assert_eq!(fc.status(), ServingStatus::NOT_MEMBER, "{case}");
            assert_eq!(fc.db().unwrap().encoder(), Encoder::Hierarchical);

            env.fs.heal();
            new_term_with(&fc, &natural_term(2)).await.unwrap();
            assert_eq!(fc.db().unwrap().encoder(), Encoder::Natural);
            fc.close().await.unwrap();
        });
    }
}

#[test]
fn test_follower_controller_new_term_fails_to_recover_database() {
    for delete_shard in [false, true] {
        on_disk("follower-no-recovery", async |env| {
            let fc = env.open().await;

            env.fs.fail_when(|op, _| op == Op::Lock);
            let err = new_term_with(&fc, &natural_term(1)).await.unwrap_err();
            assert!(matches!(err, FollowerError::Unavailable { .. }), "{err}");
            assert!(err.to_string().contains("injected (Lock)"), "{err}");
            assert!(fc.db.borrow().is_none());

            env.fs.heal();
            if delete_shard {
                delete(&fc, 1).await.unwrap();
            } else {
                fc.close().await.unwrap();
            }
        });
    }
}

#[test]
fn test_follower_controller_new_term_converts_after_interrupted_conversion() {
    on_disk("follower-interrupted-conversion", async |env| {
        let fc = env.follower_with_records().await;
        let mut tmp = env.kv.database_dir(NAMESPACE, SHARD).into_os_string();
        tmp.push("-tmp-natural");
        env.fs
            .fail_when(move |op, path| op == Op::Rename && path == tmp);

        new_term_with(&fc, &natural_term(2)).await.unwrap_err();
        env.fs.heal();
        assert_eq!(fc.db().unwrap().encoder(), Encoder::Hierarchical);
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("1"));
        fc.close().await.unwrap();

        let fc = env.open().await;
        new_term_with(&fc, &natural_term(2)).await.unwrap();
        assert_eq!(fc.db().unwrap().encoder(), Encoder::Natural);
        assert_eq!(fc.commit_offset(), 1);
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("1"));
        fc.close().await.unwrap();
    });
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
        simulate(async |env| {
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
fn test_follower_controller_new_term_fails_when_term_update_or_wal_sync_fails() {
    let mut contexts = Vec::new();
    let cases = [false, true].map(|reopened| (1..=40).map(move |n| (reopened, n)));
    for (reopened, n) in cases.into_iter().flatten() {
        let failed = simulate(async |env| {
            let fc = if reopened {
                env.follower_with_records().await.close().await.unwrap();
                env.open().await
            } else {
                let fc = env.replicating_follower().await;
                fc.wal.append_async(&entry(1, 0), None).await.unwrap();
                fc
            };
            env.fs.fail_at(n);
            let result = new_term(&fc, 2).await;
            env.fs.stop_failing();
            let _ = fc.close().await;
            result.err()
        });
        match failed {
            Some(FollowerError::Unavailable { context, .. }) => contexts.push(context),
            Some(err) => panic!("{n}: {err}"),
            None => {}
        }
    }
    assert!(
        contexts.iter().any(|c| c == "persistent term failed"),
        "{contexts:?}"
    );
    assert!(
        contexts.iter().any(|c| c == "wal sync failed"),
        "{contexts:?}"
    );
    assert!(
        contexts.iter().any(|c| c == "get head entry failed"),
        "{contexts:?}"
    );
}

#[test]
fn test_follower_controller_new_term_rejects_term_fenced_while_waiting_for_the_lock() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let lock = fc.rw_mutex.read().await;
        let fenced = {
            let fc = Rc::clone(&fc);
            env.runtime.spawn(async move { new_term(&fc, 2).await })
        };
        env.runtime.sleep(Duration::from_millis(1)).await;
        fc.term.set(3);
        drop(lock);
        let err = fenced.await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 2,
                    current: 3
                }
            ),
            "{err}"
        );
        let err = new_term(&fc, 2).await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 2,
                    current: 3
                }
            ),
            "{err}"
        );
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_truncate_fails_when_wal_truncate_fails() {
    let mut failures = Vec::new();
    for n in 1.. {
        let failed = simulate(async |env| {
            let fc = env.replicating_follower().await;
            append(&fc, 1, 0..3).await;
            new_term(&fc, 2).await.unwrap();
            env.fs.fail_at(n);
            let result = truncate(&fc, 2, 1, 0).await;
            env.fs.stop_failing();
            let _ = fc.close().await;
            result.err()
        });
        match failed {
            Some(err) => failures.push(err.to_string()),
            None => break,
        }
    }
    assert!(!failures.is_empty());
    for failure in failures {
        assert!(
            failure.starts_with(
                "failed to truncate wal. truncate-offset: 0 - wal-last-offset: 2: oxia: resource \
                 unavailable; "
            ),
            "{failure}"
        );
    }
}

#[test]
fn test_follower_controller_truncate_refuses_below_the_commit_offset() {
    simulate(async |env| {
        env.write_db(1, 0..2).await;
        let fc = env.open().await;
        append(&fc, 1, 0..3).await;
        assert_eq!(fc.commit_offset(), 1);

        new_term(&fc, 2).await.unwrap();
        let err = truncate(&fc, 2, 1, 0).await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::TruncateBelowCommitOffset {
                    offset: 0,
                    commit_offset: 1
                }
            ),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "truncating below the commit offset. truncate-offset: 0 - commit-offset: 1: oxia: \
             resource conflict"
        );
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.wal.last_offset(), 2);
        let resp = truncate(&fc, 2, 1, 1).await.unwrap();
        assert_eq!(resp.head_entry_id.offset, 1);
        assert_eq!(fc.wal.last_offset(), 1);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_delete_and_close_fail_when_the_files_fail() {
    for delete_shard in [true, false] {
        let mut failures = 0;
        for n in 1.. {
            let failed = simulate(async |env| {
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
            });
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
}

#[test]
fn test_follower_duplicate_entry_ack_after_reconnect() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();

        let stream = env.append_entries(&fc, 1);
        for i in 0..10 {
            stream
                .add_request(add_request(1, i, &[("a", "0")], INVALID_OFFSET))
                .await;
            assert_eq!(stream.get_response().await, i);
        }
        assert!(matches!(
            stream.cancel().await,
            Err(FollowerError::Canceled)
        ));

        let stream = env.append_entries(&fc, 1);
        for i in 0..10 {
            stream
                .add_request(add_request(1, i, &[("a", "0")], INVALID_OFFSET))
                .await;
        }
        for i in 0..10 {
            assert_eq!(stream.get_response().await, i);
        }
        stream
            .add_request(add_request(1, 10, &[("a", "1")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 10);
        assert!(matches!(
            stream.cancel().await,
            Err(FollowerError::Canceled)
        ));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_duplicate_entry_ack_concurrent_appends() {
    const NUM_ENTRIES: i64 = 100;
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();

        let stream = env.append_entries(&fc, 1);
        for i in 0..NUM_ENTRIES {
            stream
                .add_request(add_request(1, i, &[("a", "0")], INVALID_OFFSET))
                .await;
        }
        for i in 0..NUM_ENTRIES {
            assert_eq!(stream.get_response().await, i);
        }
        assert!(matches!(
            stream.cancel().await,
            Err(FollowerError::Canceled)
        ));

        let stream = env.append_entries(&fc, 1);
        for i in 0..2 * NUM_ENTRIES {
            stream
                .add_request(add_request(1, i, &[("a", "0")], INVALID_OFFSET))
                .await;
        }
        for i in 0..2 * NUM_ENTRIES {
            assert_eq!(stream.get_response().await, i);
        }
        assert!(matches!(
            stream.cancel().await,
            Err(FollowerError::Canceled)
        ));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_reject_entries_with_different_term() {
    simulate(async |env| {
        let db = env.open_db().await;
        db.update_term(5, &TermOptions::default(), 0).await.unwrap();
        db.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 5);

        let stream = env.append_entries(&fc, INVALID_TERM);
        stream
            .add_request(add_request(1, 0, &[("a", "1"), ("b", "1")], INVALID_OFFSET))
            .await;
        let err = stream.join().await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 1,
                    current: 5
                }
            ),
            "{err}"
        );
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 5);

        let stream = env.append_entries(&fc, INVALID_TERM);
        stream
            .add_request(add_request(5, 0, &[("a", "2"), ("b", "2")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));

        let fc = env.open().await;
        let stream = env.append_entries(&fc, INVALID_TERM);
        stream
            .add_request(add_request(6, 0, &[("a", "2"), ("b", "2")], INVALID_OFFSET))
            .await;
        let err = stream.join().await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 6,
                    current: 5
                }
            ),
            "{err}"
        );
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 5);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_disconnect_leader() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        env.eventually(|| fc.log_synchronizer_is_valid()).await;

        new_term(&fc, 2).await.unwrap();
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));

        let stream = env.append_entries(&fc, 2);
        env.eventually(|| fc.log_synchronizer_is_valid()).await;
        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));
    });
}

#[test]
fn test_follower_dup_entries() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        for (offset, ack) in [(0, 0), (0, 0), (1, 1), (0, 0)] {
            stream
                .add_request(add_request(
                    1,
                    offset,
                    &[("a", "0"), ("b", "1")],
                    INVALID_OFFSET,
                ))
                .await;
            assert_eq!(stream.get_response().await, ack);
        }
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    });
}

#[test]
fn test_follower_controller_append_entries_replaces_stale_stream() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stale = env.append_entries(&fc, 1);
        env.eventually(|| fc.log_synchronizer_is_valid()).await;

        let reconnected = env.append_entries(&fc, 1);
        assert!(matches!(stale.join().await, Err(FollowerError::Canceled)));
        reconnected
            .add_request(add_request(1, 0, &[("a", "0")], INVALID_OFFSET))
            .await;
        assert_eq!(reconnected.get_response().await, 0);
        fc.close().await.unwrap();
        assert!(matches!(
            reconnected.join().await,
            Err(FollowerError::Canceled)
        ));
    });
}

#[test]
fn test_follower_controller_append_entries_keeps_stream_of_current_term() {
    for stream_term in [1, INVALID_TERM] {
        simulate(async |env| {
            let fc = env.open().await;
            new_term(&fc, 2).await.unwrap();
            let current = env.append_entries(&fc, 2);
            env.eventually(|| fc.log_synchronizer_is_valid()).await;

            let stale = env.append_entries(&fc, stream_term);
            let err = stale.join().await.unwrap_err();
            if stream_term == 1 {
                assert!(matches!(err, FollowerError::InvalidTerm { .. }), "{err}");
            } else {
                assert!(matches!(err, FollowerError::Replicating), "{err}");
            }

            current
                .add_request(add_request(2, 0, &[("a", "0")], INVALID_OFFSET))
                .await;
            assert_eq!(current.get_response().await, 0);
            fc.close().await.unwrap();
            assert!(matches!(current.join().await, Err(FollowerError::Canceled)));
        });
    }
}

#[test]
fn test_follower_reject_gap_on_empty_wal() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 5, &[("a", "0")], INVALID_OFFSET))
            .await;
        let (err, status) = stream.end_with_status().await;
        let err = err.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidNextOffset {
                    offset: 5,
                    last: -1
                }
            ),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "entry 5 can not immediately follow -1: invalid argument: invalid next offset in wal"
        );
        assert_eq!(status.code(), Code::Unknown);

        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);
        stream
            .add_request(add_request(1, 1, &[("a", "1")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 1);
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    });
}

#[test]
fn test_follower_cumulative_acks() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, 1, 0).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        const ENTRIES: i64 = 10;
        for i in 0..ENTRIES {
            let mut req = add_request(1, i, &[("k", &i.to_string())], INVALID_OFFSET);
            req.cumulative_acks_supported = true;
            stream.add_request(req).await;
        }
        let mut last = -1;
        let mut acks = 0;
        while last < ENTRIES - 1 {
            let offset = stream.get_response().await;
            assert!(offset > last);
            last = offset;
            acks += 1;
        }
        assert_eq!(last, ENTRIES - 1);
        assert!(acks <= ENTRIES);
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    });
}

#[test]
fn test_follower_controller_append_entries_rejects_not_member() {
    simulate(async |env| {
        let fc = env.open().await;
        let stream = env.append_entries(&fc, 1);
        let (err, status) = stream.end_with_status().await;
        assert!(matches!(err, Err(FollowerError::NotMember)), "{err:?}");
        assert_eq!(status.code(), Code::Aborted);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_rejects_truncate_and_snapshot_while_replicating() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        env.eventually(|| fc.log_synchronizer_is_valid()).await;

        let err = truncate(&fc, 1, 1, 0).await.unwrap_err();
        assert!(matches!(err, FollowerError::Replicating), "{err}");
        let (err, _) = env.install_snapshot_with_status(&fc, &[]).await;
        assert!(matches!(err, Err(FollowerError::Replicating)), "{err:?}");
        assert!(matches!(
            stream.cancel().await,
            Err(FollowerError::Canceled)
        ));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_new_term_reports_the_advertised_commit_offset() {
    simulate(async |env| {
        let fc = env.replicating_follower().await;
        let stream = env.append_entries(&fc, 1);
        for offset in 0..2 {
            stream
                .add_request(add_request(1, offset, &[("a", "0")], INVALID_OFFSET))
                .await;
            assert_eq!(stream.get_response().await, offset);
        }
        stream.add_request(advertisement(1)).await;
        env.eventually(|| fc.advertised_commit_offset.get() == 1)
            .await;
        let (result, status) = stream.end_with_status().await;
        result.unwrap();
        assert_eq!(status.code(), Code::Ok);

        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(res.commit_offset, Some(1));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_error_statuses() {
    let errors = [
        (FollowerError::Closed, Code::FailedPrecondition),
        (FollowerError::Replicating, Code::FailedPrecondition),
        (FollowerError::Busy, Code::FailedPrecondition),
        (FollowerError::NotMember, Code::Aborted),
        (
            FollowerError::TruncateBelowCommitOffset {
                offset: 0,
                commit_offset: 1,
            },
            Code::FailedPrecondition,
        ),
        (
            FollowerError::InvalidTerm {
                term: 1,
                current: 2,
            },
            Code::FailedPrecondition,
        ),
        (
            FollowerError::UnsupportedFeatures {
                term: 1,
                features: Vec::new(),
            },
            Code::FailedPrecondition,
        ),
        (
            FollowerError::InvalidStatus {
                status: ServingStatus::FENCED,
            },
            Code::FailedPrecondition,
        ),
        (
            unavailable("x", FollowerError::Wal(WalError::Closed)),
            Code::Unavailable,
        ),
        (
            FollowerError::InvalidNextOffset { offset: 5, last: 3 },
            Code::Unknown,
        ),
        (FollowerError::Canceled, Code::Unknown),
        (
            FollowerError::InvalidMessage(LogEntryView::decode_view(&[0xff]).unwrap_err()),
            Code::Internal,
        ),
        (FollowerError::Wal(WalError::Closed), Code::Unknown),
        (FollowerError::Db(DbError::Closed), Code::Unknown),
        (
            FollowerError::Apply(StateMachineError::UnknownEntryType),
            Code::Unknown,
        ),
    ];
    for (error, code) in errors {
        let message = error.to_string();
        let status = Status::from(error);
        assert_eq!(status.code(), code, "{message}");
        assert_eq!(status.message(), message);
    }
    assert_eq!(
        unavailable("x", FollowerError::Db(DbError::Closed)).to_string(),
        format!("x: oxia: resource unavailable; {}", DbError::Closed)
    );
}

#[test]
fn test_follower() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);

        let fence_res = new_term(&fc, 1).await.unwrap();
        assert_eq!(head(&fence_res), (INVALID_TERM, INVALID_OFFSET));
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);

        let truncate_resp = truncate(&fc, 1, 1, 0).await.unwrap();
        assert_eq!(truncate_resp.head_entry_id.term, 1);
        assert_eq!(truncate_resp.head_entry_id.offset, INVALID_OFFSET);
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);

        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        stream
            .add_request(add_request(1, 1, &[("a", "4"), ("b", "5")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 1);
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        assert_eq!(fc.term(), 1);

        fc.close().await.unwrap();
        stream.join().await.unwrap_err();

        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);
        new_term(&fc, 2).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 2);
        let truncate_resp = truncate(&fc, 2, 1, 0).await.unwrap();
        assert_eq!(truncate_resp.head_entry_id.term, 2);
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);

        let stream = env.append_entries(&fc, 2);
        for offset in 0..3 {
            stream
                .add_request(add_request(
                    2,
                    offset,
                    &[("a", "4"), ("b", "5")],
                    INVALID_OFFSET,
                ))
                .await;
            assert_eq!(stream.get_response().await, offset);
            assert_eq!(fc.status(), ServingStatus::FOLLOWER);
            assert_eq!(fc.term(), 2);
        }

        assert_eq!(read_value(&fc, "a").await, None);
        assert_eq!(read_value(&fc, "b").await, None);

        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));
    });
}

#[test]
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
fn test_reading_up_to_commit_offset() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, 0, INVALID_OFFSET).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);

        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], INVALID_OFFSET))
            .await;
        stream
            .add_request(add_request(1, 1, &[("a", "2"), ("b", "3")], 0))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(stream.get_response().await, 1);
        env.eventually(|| fc.commit_offset() == 0).await;

        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("0"));
        assert_eq!(read_value(&fc, "b").await.as_deref(), Some("1"));

        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));
    });
}

#[test]
fn test_follower_advance_commit_offset_to_head() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], 10))
            .await;
        assert_eq!(stream.get_response().await, 0);
        env.eventually(|| fc.commit_offset() == 0).await;
        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));
    });
}

#[test]
fn test_follower_duplicate_new_term_in_follower_state() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], 10))
            .await;
        assert_eq!(stream.get_response().await, 0);
        env.eventually(|| fc.commit_offset() == 0).await;

        let r = new_term(&fc, 1).await.unwrap();
        assert_eq!(head(&r), (1, 0));
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));

        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 1, &[("a", "1"), ("b", "2")], 11))
            .await;
        assert_eq!(stream.get_response().await, 1);
        env.eventually(|| fc.commit_offset() == 1).await;
        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));
    });
}

#[test]
fn test_follower_commit_offset_last_entry() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], 0))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        env.eventually(|| fc.commit_offset() == 0).await;
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("0"));
        assert_eq!(read_value(&fc, "b").await.as_deref(), Some("1"));
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    });
}

#[test]
fn test_follower_controller_new_term_wakes_the_state_applier() {
    for last in [add_request(1, 2, &[("a", "2")], 1), advertisement(1)] {
        simulate(async |env| {
            let fc = env.replicating_follower().await;
            let held = fc.wal.hold_syncs().await;
            let stream = env.append_entries(&fc, 1);
            for offset in 0..2 {
                stream
                    .add_request(add_request(
                        1,
                        offset,
                        &[("a", &offset.to_string())],
                        INVALID_OFFSET,
                    ))
                    .await;
            }
            stream.add_request(last.clone()).await;
            env.eventually(|| fc.advertised_commit_offset.get() == 1)
                .await;
            let canceled = env.runtime.spawn(stream.cancel());
            yield_now().await;
            drop(held);
            assert!(matches!(canceled.await, Err(FollowerError::Canceled)));
            assert_eq!(fc.commit_offset(), INVALID_OFFSET);

            let res = new_term(&fc, 2).await.unwrap();
            assert_eq!(res.commit_offset, Some(1));
            env.eventually(|| fc.commit_offset() == 1).await;
            assert_eq!(read_value(&fc, "a").await.as_deref(), Some("1"));
            fc.close().await.unwrap();
        });
    }
}

#[test]
fn test_follower_controller_state_applier_logs_at_debug_level() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let fc = env.replicating_follower().await;
            env.append_uncommitted_entries(&fc, 1).await;
            let stream = env.append_entries(&fc, 1);
            stream.add_request(advertisement(0)).await;
            env.eventually(|| fc.commit_offset() == 0).await;
            assert!(matches!(
                stream.cancel().await,
                Err(FollowerError::Canceled)
            ));
            fc.close().await.unwrap();
        });
    });
    for message in ["Apply committed entries", "Reading entry"] {
        assert!(logs.iter().any(|line| line.contains(message)), "{logs:#?}");
    }
}

#[test]
fn test_follower_controller_state_applier_logs_a_log_that_starts_after_the_database() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let fc = env.open().await;
            append(&fc, 1, 5..8).await;
            fc.close().await.unwrap();
            let fc = env.open().await;
            new_term(&fc, 1).await.unwrap();
            truncate(&fc, 1, 1, 7).await.unwrap();
            let stream = env.append_entries(&fc, 1);
            stream.add_request(advertisement(7)).await;
            env.runtime.sleep(Duration::from_secs(1)).await;
            assert_eq!(fc.commit_offset(), INVALID_OFFSET);
            assert!(matches!(
                stream.cancel().await,
                Err(FollowerError::Canceled)
            ));
            fc.close().await.unwrap();
        });
    });
    let failed = "Error opening reader used for applying committed entries";
    assert!(logs.iter().any(|line| line.contains(failed)), "{logs:#?}");
}

#[test]
fn test_follower_rejected_write() {
    let sequential_put = |value: &str, deltas: &[u64]| {
        let mut put = put("s", value);
        put.partition_key = Some("s".into());
        put.sequence_key_delta = deltas.to_vec();
        put
    };
    for rejected in [
        puts(vec![sequential_put("1", &[1])]),
        WriteRequest {
            delete_ranges: vec![delete_range("a", "")],
            ..WriteRequest::default()
        },
    ] {
        simulate(async |env| {
            let db = Db::open(&env.kv, NAMESPACE, SHARD, Some(Encoder::Natural))
                .await
                .unwrap();
            db.close().await.unwrap();
            let fc = env.replicating_follower().await;
            let stream = env.append_entries(&fc, 1);
            let append = |offset, request, commit_offset| {
                let mut entry = write_entry(offset, request);
                entry.term = 1;
                Append {
                    term: 1,
                    entry: entry.into(),
                    commit_offset,
                    ..Append::default()
                }
            };
            let first = puts(vec![put("a", "a"), sequential_put("0", &[1, 1])]);
            stream.add_request(append(0, first, INVALID_OFFSET)).await;
            stream.add_request(append(1, rejected.clone(), 0)).await;
            let last = puts(vec![put("b", "b")]);
            stream.add_request(append(2, last, 2)).await;
            for offset in 0..3 {
                assert_eq!(stream.get_response().await, offset);
            }
            while fc.commit_offset() != 2 {
                env.runtime.sleep(Duration::from_millis(10)).await;
            }

            let keys = list(&fc.db().unwrap(), &ListRequest::default()).await;
            assert_eq!(
                keys,
                ["a", "b", "s-00000000000000000001-00000000000000000001"]
            );

            fc.close().await.unwrap();
            stream.join().await.unwrap_err();
            let fc = env.open().await;
            assert_eq!(fc.commit_offset(), 2);
            fc.close().await.unwrap();
        });
    }
}

#[test]
fn test_follower_controller_state_applier_retries_entries_failing_to_apply() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let fc = env.replicating_follower().await;
            let stream = env.append_entries(&fc, 1);
            let mut append = add_request(1, 0, &[("a", "0")], 0);
            append.entry.as_option_mut().unwrap().value = vec![0xff];
            stream.add_request(append).await;
            assert_eq!(stream.get_response().await, 0);
            env.runtime.sleep(Duration::from_secs(1)).await;
            assert_eq!(fc.commit_offset(), INVALID_OFFSET);
            fc.close().await.unwrap();
            stream.join().await.unwrap_err();
        });
    });
    let retries = logs
        .iter()
        .filter(|line| line.contains("State applier failed, retrying"))
        .count();
    assert!(retries > 1, "{logs:#?}");
    assert!(reads_of(&logs, 0) >= 2, "{logs:#?}");
}

#[test]
fn test_follower_install_snapshot_while_applying_entries() {
    install_snapshot_while_applying_entries(99);
}

#[test]
fn test_follower_install_snapshot_below_applied_entries() {
    install_snapshot_while_applying_entries(4);
}

fn install_snapshot_while_applying_entries(last: i64) {
    let mut logs = Vec::new();
    let cases = [true, false]
        .map(|restarted| (0..16).flat_map(move |seed| [5, 10, 15].map(|n| (restarted, seed, n))));
    for (restarted, seed, n) in cases.into_iter().flatten() {
        logs.extend(capture_logs(|| {
            simulate_seed(seed, async |env| {
                let mut fc = env.replicating_follower().await;
                env.append_uncommitted_entries(&fc, 20).await;
                if restarted {
                    fc.close().await.unwrap();
                    fc = env.open().await;
                    truncate(&fc, 1, 1, 19).await.unwrap();
                }
                let chunks = env.snapshot_chunks_up_to(1, last).await;
                let stream = env.append_entries(&fc, 1);
                env.fs.pause_at(n);
                stream
                    .add_request(add_request(1, 20, &[("b", "20")], 19))
                    .await;
                assert_eq!(stream.get_response().await, 20);
                assert!(matches!(
                    stream.cancel().await,
                    Err(FollowerError::Canceled)
                ));
                env.install_snapshot(&fc, &chunks).await.unwrap();
                env.runtime.sleep(Duration::from_secs(1)).await;
                assert_eq!(fc.commit_offset(), last);
                let db_commit_offset = fc.db().unwrap().read_commit_offset().await;
                assert_eq!(db_commit_offset.unwrap(), last);
                assert_eq!(read_value(&fc, "a").await, None);
                assert_eq!(read_value(&fc, "b").await, None);
                let key = format!("key-{last}");
                let value = format!("value-{last}");
                assert_eq!(read_value(&fc, &key).await, Some(value));

                let stream = env.append_entries(&fc, 1);
                let mut append = add_request(1, last + 1, &[("b", "next")], last);
                append.cumulative_acks_supported = true;
                stream.add_request(append).await;
                assert_eq!(stream.get_response().await, last + 1);
                env.runtime.sleep(Duration::from_secs(1)).await;
                assert_eq!(fc.commit_offset(), last);
                stream.add_request(advertisement(last + 1)).await;
                env.eventually(|| fc.commit_offset() == last + 1).await;
                assert_eq!(read_value(&fc, "b").await.as_deref(), Some("next"));
                fc.close().await.unwrap();
                stream.join().await.unwrap_err();
            });
        }));
    }
    let discarded = "Discarded the committed entries read before the snapshot install";
    assert!(logs.iter().any(|line| line.contains(discarded)));
}

#[test]
fn test_follower_controller_state_applier_retries_when_the_log_fails_to_read() {
    let mut logs = Vec::new();
    for n in 1..=10 {
        logs.extend(capture_logs(|| {
            simulate(async |env| {
                let fc = env.replicating_follower().await;
                env.append_uncommitted_entries(&fc, 5).await;
                fc.close().await.unwrap();
                let fc = env.open().await;
                truncate(&fc, 1, 1, 4).await.unwrap();
                let stream = env.append_entries(&fc, 1);
                env.fs.fail_at(n);
                stream.add_request(advertisement(4)).await;
                env.eventually(|| fc.commit_offset() == 4).await;
                env.fs.stop_failing();
                assert_eq!(read_value(&fc, "a").await.as_deref(), Some("4"));
                assert!(matches!(
                    stream.cancel().await,
                    Err(FollowerError::Canceled)
                ));
                fc.close().await.unwrap();
            });
        }));
    }
    assert!(
        logs.iter()
            .any(|line| line.contains("Error reading committed entry")),
        "{logs:#?}"
    );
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
fn test_follower_split_hash_range_filtering() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        fc.set_split_hash_range(split_test_hash_range(), None, 1)
            .await;
        env.install_split_test_snapshot(&fc, 1, &TermOptions::default())
            .await;
        assert_split_test_keys(
            &fc,
            &[
                ("a", "snapshot-a"),
                ("b", "snapshot-b"),
                ("c", "snapshot-c"),
                ("e", "snapshot-e"),
            ],
        )
        .await;

        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 6, &[("a", "wal-a"), ("d", "wal-d")], -1))
            .await;
        while stream.get_response().await != 6 {}
        stream
            .add_request(add_request(1, 7, &[("f", "wal-f"), ("c", "wal-c")], 7))
            .await;
        assert_eq!(stream.get_response().await, 7);
        env.eventually(|| fc.commit_offset() == 7).await;
        assert_split_test_keys(
            &fc,
            &[
                ("a", "wal-a"),
                ("b", "snapshot-b"),
                ("c", "wal-c"),
                ("e", "snapshot-e"),
            ],
        )
        .await;
        let _ = stream.cancel().await;
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_split_snapshot_filter_survives_crash() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        fc.set_split_hash_range(split_test_hash_range(), None, 1)
            .await;
        env.install_split_test_snapshot(&fc, 1, &TermOptions::default())
            .await;

        let crashed = env.crash(fc);
        let fc = crashed.open().await;
        assert_eq!(fc.commit_offset(), 5);
        assert_split_test_keys(
            &fc,
            &[
                ("a", "snapshot-a"),
                ("b", "snapshot-b"),
                ("c", "snapshot-c"),
                ("e", "snapshot-e"),
            ],
        )
        .await;
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_split_replay_after_crash_keeps_filter() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        fc.set_split_hash_range(split_test_hash_range(), None, 1)
            .await;
        env.install_split_test_snapshot(&fc, 1, &TermOptions::default())
            .await;
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 6, &[("a", "wal-a"), ("d", "wal-d")], -1))
            .await;
        stream
            .add_request(add_request(1, 7, &[("f", "wal-f"), ("c", "wal-c")], 7))
            .await;
        env.eventually(|| fc.commit_offset() == 7).await;
        let expected = [
            ("a", "wal-a"),
            ("b", "snapshot-b"),
            ("c", "wal-c"),
            ("e", "snapshot-e"),
        ];
        assert_split_test_keys(&fc, &expected).await;

        drop(stream);
        let crashed = env.crash(fc);
        let lc = LeaderController::open(
            &crashed.kv,
            &crashed.wal,
            env.runtime.clone(),
            Rc::new(FakeReplicationRpc::default()),
            NAMESPACE,
            SHARD,
            None,
        )
        .await
        .unwrap();
        leader_new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        lc.close().await.unwrap();

        let fc = crashed.open().await;
        assert_split_test_keys(&fc, &expected).await;
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_split_hash_range_ends_at_new_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        fc.set_split_hash_range(split_test_hash_range(), None, 1)
            .await;
        env.install_split_test_snapshot(&fc, 1, &TermOptions::default())
            .await;

        new_term(&fc, 2).await.unwrap();
        fc.set_split_hash_range(split_test_hash_range(), None, 1)
            .await;
        let stream = env.append_entries(&fc, 2);
        stream
            .add_request(add_request(2, 6, &[("a", "child-a"), ("d", "child-d")], 6))
            .await;
        env.eventually(|| fc.commit_offset() == 6).await;
        assert_split_test_keys(
            &fc,
            &[
                ("a", "child-a"),
                ("b", "snapshot-b"),
                ("c", "snapshot-c"),
                ("d", "child-d"),
                ("e", "snapshot-e"),
            ],
        )
        .await;

        stream.end().await.unwrap();
        env.install_split_test_snapshot(&fc, 2, &TermOptions::default())
            .await;
        let all: Vec<_> = SPLIT_TEST_KEYS
            .iter()
            .map(|key| (*key, format!("snapshot-{key}")))
            .collect();
        let all: Vec<_> = all.iter().map(|(k, v)| (*k, v.as_str())).collect();
        assert_split_test_keys(&fc, &all).await;
        assert_eq!(fc.db().unwrap().split_filter(), None);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_install_snapshot_fails_when_split_filter_fails() {
    let mut failed = false;
    for n in 1..=200 {
        let result = simulate(async |env| {
            let fc = env.open().await;
            new_term(&fc, 1).await.unwrap();
            fc.set_split_hash_range(split_test_hash_range(), None, 1)
                .await;
            let chunks = env
                .split_test_snapshot_chunks(1, &TermOptions::default())
                .await;
            env.fs.fail_at(n);
            let result = env.install_snapshot(&fc, &chunks).await;
            env.fs.stop_failing();
            let status = fc.status();
            let _ = fc.close().await;
            (result, status)
        });
        match result {
            (Err(FollowerError::Unavailable { context, .. }), status)
                if context == "failed to filter snapshot for split" =>
            {
                assert_ne!(status, ServingStatus::FOLLOWER);
                failed = true;
            }
            (Err(_) | Ok(()), _) => {}
        }
    }
    assert!(failed, "the filter never failed");
}

#[test]
fn test_follower_split_deferred_filter() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        fc.set_split_hash_range(split_test_hash_range(), None, 1)
            .await;
        let options = TermOptions {
            features: vec![Feature::FEATURE_SPLIT_DEFERRED_FILTER.into()],
            ..TermOptions::default()
        };
        env.install_split_test_snapshot(&fc, 1, &options).await;

        let range = split_test_hash_range();
        let expected_filter = DeferredSplitFilter {
            min_hash: range.min,
            max_hash: range.max,
            parent_term: 1,
            cursor: Vec::new(),
        };
        let db = fc.db().unwrap();
        assert_eq!(
            db.deferred_split_filter().as_deref(),
            Some(&expected_filter)
        );
        assert_eq!(db.split_filter(), None);
        let snapshot = [
            ("a", "snapshot-a"),
            ("b", "snapshot-b"),
            ("c", "snapshot-c"),
            ("e", "snapshot-e"),
        ];
        assert_split_test_keys(&fc, &snapshot).await;
        for key in ["d", "f"] {
            let mut buf = GetBuf::new();
            let found = db
                .raw_kv()
                .get(
                    key.as_bytes(),
                    Comparison::Equal,
                    IteratorOpts::NO_INTERNAL_KEYS,
                    &mut buf,
                )
                .await
                .unwrap();
            assert!(found, "{key}");
        }

        let stream = env.append_entries(&fc, 1);
        let request = puts(vec![PutRequest {
            expected_version_id: Some(3),
            ..put("d", "wal-d")
        }]);
        let mut entry = write_entry(6, request);
        entry.term = 1;
        stream
            .add_request(Append {
                term: 1,
                entry: entry.into(),
                commit_offset: INVALID_OFFSET,
                ..Append::default()
            })
            .await;
        stream
            .add_request(add_request(1, 7, &[("a", "wal-a")], 7))
            .await;
        env.eventually(|| fc.commit_offset() == 7).await;
        let db = fc.db().unwrap();
        let response = oxia_db::tests::get(&db, &oxia_db::tests::get_value("a"))
            .await
            .unwrap();
        assert_eq!(response.version.version_id, 7);
        assert_split_test_keys(
            &fc,
            &[
                ("a", "wal-a"),
                ("b", "snapshot-b"),
                ("c", "snapshot-c"),
                ("e", "snapshot-e"),
            ],
        )
        .await;

        drop(stream);
        let crashed = env.crash(fc);
        let fc = crashed.open().await;
        let db = fc.db().unwrap();
        assert_eq!(
            db.deferred_split_filter().as_deref(),
            Some(&expected_filter)
        );
        assert_split_test_keys(&fc, &snapshot).await;
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_split_deferred_filter_notifications() {
    let parent = HashRange {
        min: 0,
        max: 0x7fff_ffff,
        ..HashRange::default()
    };
    let cases = [
        (Some(parent), vec!["b", "c", "d", "f"]),
        (None, SPLIT_TEST_KEYS.to_vec()),
    ];
    for (parent_range, keys) in cases {
        simulate(async |env| {
            let fc = env.open().await;
            new_term(&fc, 1).await.unwrap();
            let child = HashRange {
                min: 0x4000_0000,
                max: 0x7fff_ffff,
                ..HashRange::default()
            };
            fc.set_split_hash_range(child, parent_range.clone(), 1)
                .await;
            let options = TermOptions {
                notifications_enabled: true,
                features: vec![Feature::FEATURE_SPLIT_DEFERRED_FILTER.into()],
                ..TermOptions::default()
            };
            env.install_split_test_snapshot(&fc, 1, &options).await;

            let db = fc.db().unwrap();
            let mut reader = db.notifications_reader(0);
            let batches = oxia_db::tests::read_notifications(&db, &mut reader)
                .await
                .unwrap()
                .unwrap();
            let notified: Vec<String> = batches
                .iter()
                .flat_map(oxia_db::tests::notification_keys)
                .collect();
            assert_eq!(notified, keys, "{parent_range:?}");
            drop(db);
            fc.close().await.unwrap();
        });
    }
}

#[test]
fn test_follower_crash_after_wal_trim() {
    let wal_options = || wal::FactoryOptions {
        base_dir: "wal".into(),
        log: wal::Options {
            segment_size: 4 * 1024,
            sync_data: true,
        },
        trimmer: wal::TrimmerOptions {
            retention: Duration::from_secs(3600),
            check_interval: Duration::from_secs(60),
        },
    };
    simulate(async |env| {
        let wal = wal::Factory::new(env.fs.clone(), env.runtime.clone(), wal_options());
        let fc = FollowerController::new(
            Rc::clone(&env.kv),
            &wal,
            env.runtime.clone(),
            NAMESPACE,
            SHARD,
            None,
        )
        .await
        .unwrap();
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        let value = "v".repeat(500);
        let timestamp = fc.now_millis();
        for offset in 0..=20 {
            let key = format!("key-{offset:02}");
            let mut append = add_request(1, offset, &[(&key, &value)], offset - 1);
            append.entry.as_option_mut().unwrap().timestamp = timestamp;
            stream.add_request(append).await;
        }
        env.eventually(|| fc.commit_offset() == 19).await;
        assert_eq!(fc.wal.first_offset(), 0);

        env.runtime.sleep(Duration::from_secs(2 * 3600)).await;
        assert_eq!(fc.wal.first_offset(), 19);

        drop(stream);
        let crashed = env.crash(fc);
        let wal = wal::Factory::new(env.fs.clone(), env.runtime.clone(), wal_options());
        let fc = FollowerController::new(
            Rc::clone(&crashed.kv),
            &wal,
            env.runtime.clone(),
            NAMESPACE,
            SHARD,
            None,
        )
        .await
        .unwrap();
        assert!(fc.wal.first_offset() > 0);
        assert_eq!(fc.commit_offset(), 19);

        new_term(&fc, 2).await.unwrap();
        let stream = env.append_entries(&fc, 2);
        stream
            .add_request(add_request(2, 21, &[("key-21", &value)], 21))
            .await;
        env.eventually(|| fc.commit_offset() == 21).await;
        for offset in 0..=21 {
            let key = format!("key-{offset:02}");
            assert_eq!(read_value(&fc, &key).await, Some(value.clone()), "{key}");
        }
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    });
}

#[test]
fn test_follower_applies_received_entries_without_reading_wal() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let fc = env.replicating_follower().await;
            let stream = env.append_entries(&fc, 1);
            for offset in 0..10 {
                let value = format!("v{offset}");
                stream
                    .add_request(add_request(1, offset, &[("k", &value)], offset - 1))
                    .await;
                assert_eq!(stream.get_response().await, offset);
                env.eventually(|| fc.commit_offset() == offset - 1).await;
            }
            stream.add_request(advertisement(9)).await;
            env.eventually(|| fc.commit_offset() == 9).await;
            assert_eq!(read_value(&fc, "k").await.as_deref(), Some("v9"));
            fc.close().await.unwrap();
            stream.join().await.unwrap_err();
        });
    });
    for offset in 0..10 {
        assert_eq!(reads_of(&logs, offset), 0, "{offset}: {logs:#?}");
    }
}

#[test]
fn test_follower_reads_each_committed_entry_once() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let fc = env.replicating_follower().await;
            env.append_uncommitted_entries(&fc, 10).await;
            let stream = env.append_entries(&fc, 1);
            for offset in 0..10 {
                stream.add_request(advertisement(offset)).await;
                env.eventually(|| fc.commit_offset() == offset).await;
            }
            assert_eq!(read_value(&fc, "a").await.as_deref(), Some("9"));
            fc.close().await.unwrap();
            stream.join().await.unwrap_err();
        });
    });
    for offset in 0..10 {
        assert_eq!(reads_of(&logs, offset), 1, "{offset}: {logs:#?}");
    }
}

#[test]
fn test_follower_reads_entries_past_appended_bound_from_wal() {
    let entries = MAX_APPENDED_ENTRIES as i64 + 10;
    let logs = capture_logs(|| {
        simulate(async |env| {
            let fc = env.replicating_follower().await;
            let stream = env.append_entries(&fc, 1);
            for offset in 0..entries {
                let value = format!("v{offset}");
                stream
                    .add_request(add_request(1, offset, &[("k", &value)], INVALID_OFFSET))
                    .await;
                assert_eq!(stream.get_response().await, offset);
            }
            stream.add_request(advertisement(entries - 1)).await;
            env.eventually(|| fc.commit_offset() == entries - 1).await;
            let last = format!("v{}", entries - 1);
            assert_eq!(read_value(&fc, "k").await, Some(last));
            fc.close().await.unwrap();
            stream.join().await.unwrap_err();
        });
    });
    for offset in 0..entries {
        let reads = usize::from(offset >= MAX_APPENDED_ENTRIES as i64);
        assert_eq!(reads_of(&logs, offset), reads, "{offset}");
    }
}

#[test]
fn test_follower_applies_entries_once_synced() {
    let mut lagged = false;
    for seed in 0..16 {
        let mut applied_while_held = INVALID_OFFSET;
        let logs = capture_logs(|| {
            applied_while_held = simulate_seed(seed, async |env| {
                let fc = env.replicating_follower().await;
                let stream = env.append_entries(&fc, 1);
                let held = fc.wal.hold_syncs().await;
                stream
                    .add_request(add_request(1, 0, &[("k", "v0")], INVALID_OFFSET))
                    .await;
                env.eventually(|| fc.last_appended_offset.get() == 0).await;
                drop(held);
                stream
                    .add_request(add_request(1, 1, &[("k", "v1")], 1))
                    .await;
                let held = fc.wal.hold_syncs().await;
                env.runtime.sleep(Duration::from_secs(1)).await;
                let applied_while_held = fc.commit_offset();
                assert!(applied_while_held <= fc.wal.last_offset());
                drop(held);

                stream.add_request(advertisement(1)).await;
                env.eventually(|| fc.commit_offset() == 1).await;
                assert_eq!(read_value(&fc, "k").await.as_deref(), Some("v1"));
                fc.close().await.unwrap();
                stream.join().await.unwrap_err();
                applied_while_held
            });
        });
        let lag = logs.iter().any(|line| {
            line.contains("Apply committed entries")
                && line.contains("max_inclusive=1")
                && line.contains("head_offset=0")
        });
        if lag {
            assert_eq!(applied_while_held, 0, "{seed}");
        }
        lagged |= lag;
    }
    assert!(lagged);
}

#[test]
fn test_follower_applies_entries_replaced_after_truncate() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let fc = env.replicating_follower().await;
            let stream = env.append_entries(&fc, 1);
            for offset in 0..5 {
                let key = format!("k{offset}");
                stream
                    .add_request(add_request(1, offset, &[(&key, "term-1")], INVALID_OFFSET))
                    .await;
                assert_eq!(stream.get_response().await, offset);
            }
            assert!(matches!(
                stream.cancel().await,
                Err(FollowerError::Canceled)
            ));

            new_term(&fc, 2).await.unwrap();
            truncate(&fc, 2, 1, 1).await.unwrap();
            let stream = env.append_entries(&fc, 2);
            for offset in 2..5 {
                let key = format!("k{offset}");
                stream
                    .add_request(add_request(2, offset, &[(&key, "term-2")], 4))
                    .await;
                assert_eq!(stream.get_response().await, offset);
            }
            env.eventually(|| fc.commit_offset() == 4).await;
            for offset in 0..5 {
                let expected = if offset < 2 { "term-1" } else { "term-2" };
                let value = read_value(&fc, &format!("k{offset}")).await;
                assert_eq!(value.as_deref(), Some(expected), "{offset}");
            }
            fc.close().await.unwrap();
            stream.join().await.unwrap_err();
        });
    });
    for offset in 0..5 {
        let reads = usize::from(offset < 2);
        assert_eq!(reads_of(&logs, offset), reads, "{offset}: {logs:#?}");
    }
}

#[test]
fn test_follower_new_term_waits_for_pending_syncs() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);

        let held = fc.wal.hold_syncs().await;
        stream
            .add_request(add_request(1, 1, &[("a", "1")], INVALID_OFFSET))
            .await;
        env.eventually(|| get_status(&fc).unwrap().head_offset == 1)
            .await;
        let done = Rc::new(Cell::new(false));
        let fenced = {
            let (fc, done) = (Rc::clone(&fc), Rc::clone(&done));
            env.runtime.spawn(async move {
                let res = new_term(&fc, 2).await;
                done.set(true);
                res
            })
        };
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert!(!done.get());

        drop(held);
        let res = fenced.await.unwrap();
        assert_eq!(head(&res), (1, 1));
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));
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
    let logs = capture_logs(|| {
        simulate(async |env| {
            let fc = env.replicating_follower().await;
            append(&fc, 1, 0..1).await;
            env.fs.fail_at(1);
            let err = fc.close().await.unwrap_err();
            env.fs.stop_failing();
            assert!(matches!(err, FollowerError::Wal(_)), "{err}");
            fc.close().await.unwrap();
        });
    });
    let closed = |line: &&String| line.contains("Follower controller closed");
    assert!(
        logs.iter()
            .filter(closed)
            .all(|line| line.contains("Follower controller closed with error")),
        "{logs:#?}"
    );
    assert_eq!(logs.iter().filter(closed).count(), 1, "{logs:#?}");
}

#[test]
fn test_follower_controller_new_term_reports_the_advertised_commit_offset_while_reads_fail() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let fc = env.replicating_follower().await;
            env.append_uncommitted_entries(&fc, 3).await;
            fc.close().await.unwrap();
            let fc = env.open().await;
            truncate(&fc, 1, 1, 2).await.unwrap();

            let stream = env.append_entries(&fc, 1);
            env.fs.fail_at(1);
            stream.add_request(advertisement(1)).await;
            env.eventually(|| fc.advertised_commit_offset.get() == 1)
                .await;
            assert!(matches!(
                stream.cancel().await,
                Err(FollowerError::Canceled)
            ));

            let res = new_term(&fc, 2).await.unwrap();
            assert_eq!(res.commit_offset, Some(1));
            assert_eq!(fc.commit_offset(), INVALID_OFFSET);

            env.eventually(|| fc.commit_offset() == 1).await;
            let res = truncate(&fc, 2, INVALID_TERM, 1).await.unwrap();
            assert_eq!(res.head_entry_id.offset, 1);
            assert_eq!(fc.commit_offset(), 1);
            fc.close().await.unwrap();
        });
    });
    assert!(
        logs.iter()
            .any(|line| line.contains("Error reading committed entry")),
        "{logs:#?}"
    );
}

#[test]
fn test_follower_controller_process_committed_entries_loop_stops_after_max_inclusive() {
    simulate(async |env| {
        let fc = env.replicating_follower().await;
        env.append_uncommitted_entries(&fc, 2).await;
        let generation = fc.snapshot_generation.get();
        let mut callback = WrapperUpdateCallback::default();
        fc.apply_wal_entries(generation, INVALID_OFFSET, &mut callback)
            .await
            .unwrap();
        assert_eq!(fc.commit_offset(), INVALID_OFFSET);
        fc.apply_wal_entries(generation, 0, &mut callback)
            .await
            .unwrap();
        assert_eq!(fc.commit_offset(), 0);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_process_committed_entries_loop_stops_at_wal_end() {
    simulate(async |env| {
        let fc = env.replicating_follower().await;
        env.append_uncommitted_entries(&fc, 2).await;
        let generation = fc.snapshot_generation.get();
        let mut callback = WrapperUpdateCallback::default();
        fc.apply_wal_entries(generation, 5, &mut callback)
            .await
            .unwrap();
        assert_eq!(fc.commit_offset(), 1);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_install_snapshot_fails_when_first_chunk_fails() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let (caller, end) = env.open_stream(SEND_SNAPSHOT, 1);
        drop(caller);
        let err = fc.install_snapshot(end).await.unwrap_err();
        assert!(
            matches!(
                &err,
                FollowerError::Unavailable { context, .. }
                    if context == "failed to read first snapshot chunk"
            ),
            "{err}"
        );
        assert_eq!(fc.status(), ServingStatus::FENCED);
        fc.close().await.unwrap();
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

struct Env<F: Fs = SimFs> {
    kv: Rc<Factory<F>>,
    leader_kv: Factory<F>,
    wal: wal::Factory<F>,
    runtime: Runtime,
    fs: F,
    streams: Rc<Streams>,
    _inbox: Inbox<ToCore>,
}

impl<F: Fs + 'static> Env<F> {
    fn new(fs: F, runtime: Runtime, base_dir: &Path) -> Self {
        let kv_options = |data_dir: &str| FactoryOptions {
            data_dir: base_dir.join(data_dir),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        };
        let kv = Rc::new(Factory::new(
            StoreEnv::new(fs.clone(), runtime.clone()),
            kv_options("data"),
        ));
        let leader_kv = Factory::new(
            StoreEnv::new(fs.clone(), runtime.clone()),
            kv_options("leader"),
        );
        let wal = wal::Factory::new(
            fs.clone(),
            runtime.clone(),
            wal::FactoryOptions {
                base_dir: base_dir.join("wal"),
                log: wal::Options {
                    segment_size: 128 * 1024,
                    sync_data: true,
                },
                ..wal::FactoryOptions::default()
            },
        );
        let (sender, inbox) = inbox();
        let streams = Streams::new(CoreId(0), vec![sender]);
        Env {
            kv,
            leader_kv,
            wal,
            runtime,
            fs,
            streams,
            _inbox: inbox,
        }
    }

    async fn open(&self) -> Rc<FollowerController<F>> {
        self.open_in(NAMESPACE).await
    }

    async fn open_in(&self, namespace: &str) -> Rc<FollowerController<F>> {
        FollowerController::new(
            Rc::clone(&self.kv),
            &self.wal,
            self.runtime.clone(),
            namespace,
            SHARD,
            None,
        )
        .await
        .unwrap()
    }

    async fn open_db(&self) -> Db<F> {
        Db::open(&self.kv, NAMESPACE, SHARD, Some(Encoder::Hierarchical))
            .await
            .unwrap()
    }

    async fn write_db(&self, term: i64, offsets: std::ops::Range<i64>) {
        let db = self.open_db().await;
        for offset in offsets {
            apply(&db, &entry(term, offset)).await;
        }
        db.update_term(term, &TermOptions::default(), 0)
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    async fn replicating_follower(&self) -> Rc<FollowerController<F>> {
        let fc = self.open().await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, 1, INVALID_OFFSET).await.unwrap();
        fc
    }

    async fn append_uncommitted_entries(&self, fc: &Rc<FollowerController<SimFs>>, count: i64) {
        let stream = self.append_entries(fc, 1);
        for offset in 0..count {
            stream
                .add_request(add_request(
                    1,
                    offset,
                    &[("a", &offset.to_string())],
                    INVALID_OFFSET,
                ))
                .await;
        }
        for offset in 0..count {
            assert_eq!(stream.get_response().await, offset);
        }
        assert!(matches!(
            stream.cancel().await,
            Err(FollowerError::Canceled)
        ));
    }

    async fn follower_with_records(&self) -> Rc<FollowerController<F>> {
        self.write_db(1, 0..2).await;
        let fc = self.open().await;
        append(&fc, 1, 0..2).await;
        fc
    }

    fn open_stream(&self, path: &str, term: i64) -> (CallerEnd, ShardEnd) {
        let head = Open {
            method: find(Port::Internal, path).unwrap(),
            shard: SHARD,
            term: Some(term),
            metadata: HeaderMap::new(),
            deadline: None,
        };
        self.streams.open_here(head, None)
    }

    fn append_entries(&self, fc: &Rc<FollowerController<SimFs>>, term: i64) -> ReplicateStream {
        let (caller, end) = self.open_stream(REPLICATE, term);
        let fc = Rc::clone(fc);
        let handler = self
            .runtime
            .spawn(async move { fc.append_entries(end, term).await });
        ReplicateStream { caller, handler }
    }

    async fn install_snapshot(
        &self,
        fc: &Rc<FollowerController<SimFs>>,
        chunks: &[SnapshotChunk],
    ) -> Result<(), FollowerError> {
        let (result, status) = self.install_snapshot_with_status(fc, chunks).await;
        if result.is_ok() {
            assert_eq!(status.code(), Code::Ok);
        }
        result
    }

    async fn install_snapshot_with_status(
        &self,
        fc: &Rc<FollowerController<SimFs>>,
        chunks: &[SnapshotChunk],
    ) -> (Result<(), FollowerError>, Status) {
        let (caller, end) = self.open_stream(SEND_SNAPSHOT, 1);
        let handler = {
            let fc = Rc::clone(fc);
            self.runtime
                .spawn(async move { fc.install_snapshot(end).await })
        };
        let caller = Rc::new(caller);
        let sender = {
            let caller = Rc::clone(&caller);
            let chunks = chunks.to_vec();
            self.runtime.spawn(async move {
                for chunk in chunks {
                    caller.credit().await;
                    caller.send(Bytes::from(chunk.encode_to_vec()));
                }
                caller.half_close();
            })
        };
        let result = handler.await;
        drop(sender);
        loop {
            match caller.next().await {
                ToCaller::Message(message) => {
                    let response = SnapshotResponse::decode_from_slice(&message).unwrap();
                    assert_eq!(response.ack_offset, fc.commit_offset());
                }
                ToCaller::Close(status) => return (result, status),
                ToCaller::NotHere(_) => unreachable!("one core"),
            }
        }
    }

    async fn snapshot_chunks(&self, term: i64) -> Vec<SnapshotChunk> {
        self.snapshot_chunks_up_to(term, 99).await
    }

    async fn snapshot_chunks_up_to(&self, term: i64, last: i64) -> Vec<SnapshotChunk> {
        let db = Db::open(
            &self.leader_kv,
            NAMESPACE,
            SHARD,
            Some(Encoder::Hierarchical),
        )
        .await
        .unwrap();
        for i in 0..=last {
            let entry = write_entry(i, puts(vec![put(format!("key-{i}"), format!("value-{i}"))]));
            apply(&db, &entry).await;
        }
        db.update_term(term, &TermOptions::default(), 0)
            .await
            .unwrap();
        db.close().await.unwrap();
        self.leader_chunks(term).await
    }

    async fn leader_chunks(&self, term: i64) -> Vec<SnapshotChunk> {
        let dir = self.leader_kv.database_dir(NAMESPACE, SHARD);
        let mut chunks = Vec::new();
        for entry in self.fs.list(&dir).await.unwrap() {
            if entry.name == Path::new("LOCK") {
                continue;
            }
            let disk = self
                .fs
                .open(&dir.join(&entry.name), Access::ReadOnly)
                .await
                .unwrap();
            let len = disk.len().await.unwrap();
            let (read, buf) = disk
                .read(ReadBuf::with_len(len as usize), 0, Default::default())
                .await;
            read.unwrap();
            disk.close().await.unwrap();
            chunks.push(SnapshotChunk {
                term,
                name: entry.name.to_string_lossy().into_owned().into(),
                content: buf.into_vec(),
                chunk_index: 0,
                chunk_count: 1,
                ..SnapshotChunk::default()
            });
        }
        chunks
    }

    async fn install_split_test_snapshot(
        &self,
        fc: &Rc<FollowerController<SimFs>>,
        term: i64,
        options: &TermOptions,
    ) {
        let chunks = self.split_test_snapshot_chunks(term, options).await;
        self.install_snapshot(fc, &chunks).await.unwrap();
    }

    async fn split_test_snapshot_chunks(
        &self,
        term: i64,
        options: &TermOptions,
    ) -> Vec<SnapshotChunk> {
        let db = Db::open(
            &self.leader_kv,
            NAMESPACE,
            SHARD,
            Some(Encoder::Hierarchical),
        )
        .await
        .unwrap();
        for (offset, key) in SPLIT_TEST_KEYS.iter().enumerate() {
            let value = format!("snapshot-{key}");
            apply(
                &db,
                &write_entry(offset as i64, puts(vec![put(key, value)])),
            )
            .await;
        }
        db.update_term(term, options, 0).await.unwrap();
        db.close().await.unwrap();
        self.leader_chunks(term).await
    }

    async fn eventually(&self, condition: impl Fn() -> bool) {
        for _ in 0..1000 {
            if condition() {
                return;
            }
            self.runtime.sleep(Duration::from_millis(10)).await;
        }
        panic!("the condition never held");
    }
}

struct ReplicateStream {
    caller: CallerEnd,
    handler: JoinHandle<Result<(), FollowerError>>,
}

impl ReplicateStream {
    async fn add_request(&self, append: Append) {
        self.caller.credit().await;
        self.caller.send(Bytes::from(append.encode_to_vec()));
    }

    async fn get_response(&self) -> i64 {
        match self.caller.next().await {
            ToCaller::Message(message) => {
                self.caller.grant(credit_of(&message));
                Ack::decode_from_slice(&message).unwrap().offset
            }
            other => panic!("no ack: {other:?}"),
        }
    }

    async fn join(self) -> Result<(), FollowerError> {
        self.handler.await
    }

    async fn end(self) -> Result<(), FollowerError> {
        self.end_with_status().await.0
    }

    async fn end_with_status(self) -> (Result<(), FollowerError>, Status) {
        self.caller.half_close();
        let result = self.handler.await;
        loop {
            if let ToCaller::Close(status) = self.caller.next().await {
                return (result, status);
            }
        }
    }

    async fn cancel(self) -> Result<(), FollowerError> {
        drop(self.caller);
        self.handler.await
    }
}

fn simulate<T>(test: impl AsyncFnOnce(Env) -> T) -> T {
    simulate_seed(1, test)
}

fn simulate_seed<T>(seed: u64, test: impl AsyncFnOnce(Env) -> T) -> T {
    let simulation = Simulation::new(seed);
    let env = Env::new(SimFs::new(), simulation.runtime(), Path::new(""));
    oxia_test_util::logged(|| simulation.block_on(test(env)))
}

fn on_disk<T>(name: &str, test: impl AsyncFnOnce(Env<FaultFs>) -> T) -> T {
    let dir = TempDir::new(name);
    oxia_test_util::logged(|| {
        Runtime::block_on_compio(async |runtime| {
            test(Env::new(FaultFs::default(), runtime, &dir.0)).await
        })
        .unwrap()
    })
}

fn entry(term: i64, offset: i64) -> LogEntry {
    let mut entry = write_entry(offset, puts(vec![put("a", offset.to_string())]));
    entry.term = term;
    entry
}

fn add_request(term: i64, offset: i64, kvs: &[(&str, &str)], commit_offset: i64) -> Append {
    let request = puts(kvs.iter().map(|(k, v)| put(k, v)).collect());
    let mut entry = write_entry(offset, request);
    entry.term = term;
    Append {
        term,
        entry: entry.into(),
        commit_offset,
        ..Append::default()
    }
}

fn advertisement(commit_offset: i64) -> Append {
    Append {
        term: 1,
        commit_offset,
        ..Append::default()
    }
}

async fn append<F: Fs + 'static>(
    fc: &FollowerController<F>,
    term: i64,
    offsets: std::ops::Range<i64>,
) {
    for offset in offsets {
        fc.wal
            .append_async(&entry(term, offset), None)
            .await
            .unwrap();
    }
    fc.wal.sync().await.unwrap();
}

async fn apply<F: Fs>(db: &Db<F>, entry: &LogEntry) {
    let bytes = entry.encode_to_vec();
    let view = LogEntryView::decode_view(&bytes).unwrap();
    apply_log_entry(db, &view, &mut NoOpCallback, &mut WriteResponse::default())
        .await
        .unwrap();
}

async fn new_term<F: Fs + 'static>(
    fc: &FollowerController<F>,
    term: i64,
) -> Result<NewTermResponse, FollowerError> {
    let request = NewTermRequest {
        shard: SHARD,
        term,
        ..NewTermRequest::default()
    };
    new_term_with(fc, &request).await
}

async fn new_term_with<F: Fs + 'static>(
    fc: &FollowerController<F>,
    request: &NewTermRequest,
) -> Result<NewTermResponse, FollowerError> {
    let bytes = request.encode_to_vec();
    fc.new_term(&NewTermRequestView::decode_view(&bytes).unwrap())
        .await
}

async fn truncate<F: Fs + 'static>(
    fc: &FollowerController<F>,
    term: i64,
    head_term: i64,
    head_offset: i64,
) -> Result<TruncateResponse, FollowerError> {
    let request = TruncateRequest {
        shard: SHARD,
        term,
        head_entry_id: EntryId {
            term: head_term,
            offset: head_offset,
            ..EntryId::default()
        }
        .into(),
        ..TruncateRequest::default()
    };
    let bytes = request.encode_to_vec();
    fc.truncate(&TruncateRequestView::decode_view(&bytes).unwrap())
        .await
}

fn get_status<F: Fs + 'static>(
    fc: &FollowerController<F>,
) -> Result<GetStatusResponse, FollowerError> {
    let bytes = GetStatusRequest {
        shard: SHARD,
        ..GetStatusRequest::default()
    }
    .encode_to_vec();
    fc.get_status(&GetStatusRequestView::decode_view(&bytes).unwrap())
}

async fn delete<F: Fs + 'static>(
    fc: &FollowerController<F>,
    term: i64,
) -> Result<DeleteShardResponse, FollowerError> {
    let bytes = DeleteShardRequest {
        namespace: NAMESPACE.into(),
        shard: SHARD,
        term,
        ..DeleteShardRequest::default()
    }
    .encode_to_vec();
    fc.delete(&DeleteShardRequestView::decode_view(&bytes).unwrap())
        .await
}

fn head(response: &NewTermResponse) -> (i64, i64) {
    (response.head_entry_id.term, response.head_entry_id.offset)
}

async fn read_value<F: Fs + 'static>(fc: &FollowerController<F>, key: &str) -> Option<String> {
    let request = GetRequest {
        key: key.into(),
        include_value: true,
        comparison_type: KeyComparisonType::EQUAL.into(),
        ..GetRequest::default()
    };
    let bytes = request.encode_to_vec();
    let view = GetRequestView::decode_view(&bytes).unwrap();
    let mut response = GetResponse::default();
    let db = fc.db().unwrap();
    db.get(&view, &mut GetBuf::new(), &mut response)
        .await
        .unwrap();
    response
        .value
        .map(|value| String::from_utf8(value).unwrap())
}

fn natural_term(term: i64) -> NewTermRequest {
    NewTermRequest {
        shard: SHARD,
        term,
        options: NewTermOptions {
            key_sorting: KeySortingType::NATURAL.into(),
            ..NewTermOptions::default()
        }
        .into(),
        ..NewTermRequest::default()
    }
}

async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            return std::task::Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    })
    .await
}

fn capture_logs(run: impl FnOnce()) -> Vec<String> {
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = oxia_db::tests::Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    logs.text()
        .lines()
        .filter(|line| line.contains("follower_controller"))
        .map(|line| line.trim_start().to_owned())
        .collect()
}

const SPLIT_TEST_KEYS: [&str; 6] = ["a", "b", "c", "d", "e", "f"];

fn split_test_hash_range() -> HashRange {
    HashRange {
        min: 0,
        max: 0x7fff_ffff,
        ..HashRange::default()
    }
}

async fn assert_split_test_keys<F: Fs + 'static>(
    fc: &FollowerController<F>,
    expected: &[(&str, &str)],
) {
    for key in SPLIT_TEST_KEYS {
        let value = expected.iter().find(|(k, _)| *k == key).map(|(_, v)| *v);
        assert_eq!(read_value(fc, key).await.as_deref(), value, "{key}");
    }
}

impl Env<SimFs> {
    fn crash(&self, fc: Rc<FollowerController<SimFs>>) -> Crashed {
        self.fs.crash();
        std::mem::forget(fc);
        Crashed {
            kv: Rc::new(Factory::new(
                StoreEnv::new(self.fs.clone(), self.runtime.clone()),
                FactoryOptions {
                    data_dir: "data".into(),
                    cache_size_mb: 1,
                    use_wal: false,
                    sync_data: false,
                },
            )),
            wal: wal::Factory::new(
                self.fs.clone(),
                self.runtime.clone(),
                wal::FactoryOptions {
                    base_dir: "wal".into(),
                    log: wal::Options {
                        segment_size: 128 * 1024,
                        sync_data: true,
                    },
                    ..wal::FactoryOptions::default()
                },
            ),
            runtime: self.runtime.clone(),
        }
    }
}

struct Crashed {
    kv: Rc<Factory<SimFs>>,
    wal: wal::Factory<SimFs>,
    runtime: Runtime,
}

impl Crashed {
    async fn open(&self) -> Rc<FollowerController<SimFs>> {
        FollowerController::new(
            Rc::clone(&self.kv),
            &self.wal,
            self.runtime.clone(),
            NAMESPACE,
            SHARD,
            None,
        )
        .await
        .unwrap()
    }
}

impl<F: Fs + 'static> FollowerController<F> {
    pub fn split_hash_ranges(&self) -> (Option<HashRange>, Option<HashRange>) {
        (
            self.split_hash_range.borrow().clone(),
            self.split_parent_hash_range.borrow().clone(),
        )
    }
}

fn reads_of(logs: &[String], offset: i64) -> usize {
    let field = format!(" offset={offset}");
    logs.iter()
        .filter(|line| line.contains("Reading entry") && line.ends_with(&field))
        .count()
}
