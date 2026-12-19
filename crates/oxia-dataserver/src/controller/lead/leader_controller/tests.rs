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

use buffa::Message;
use oxia_common::constant::{
    METADATA_SPLIT_HASH_RANGE_MAX, METADATA_SPLIT_HASH_RANGE_MIN,
    METADATA_SPLIT_PARENT_HASH_RANGE_MAX, METADATA_SPLIT_PARENT_HASH_RANGE_MIN,
    MIN_SESSION_TIMEOUT,
};
use oxia_common::failpoint;
use oxia_common::rpc::grpc::Status as GrpcStatus;
use oxia_common::url::path_escape;
use oxia_proto::io::oxia::proto::v1::{
    CreateSessionRequest, DeleteRangeRequest, DeleteRequest, GetRequest, GetRequestView,
    GetResponse, GetSequenceUpdatesRequestView, KeyComparisonType, NotificationBatch,
    NotificationType, PutRequest, ReadRequest, SecondaryIndex, Status,
};
use oxia_proto::proto::__buffa::oneof::{control_request, log_entry_value};
use oxia_proto::proto::StorageEntry;
use oxia_proto::replication::{
    AddFollowerRequest, BecomeLeaderRequest, DeleteShardRequest, FollowerFeatures,
    FreezeShardRequest, NewTermOptions, NewTermRequest, RemoveObserverRequest, TruncateResponse,
};
use oxia_runtime::Simulation;
use roble::sim::SimFs;
use roble::{Access, Disk, ReadBuf, WriteBuf};
use std::future::{pending, ready};
use std::io;
use std::path::Path;
use std::time::Duration;

use super::*;
use crate::controller::lead::secondary_indexes::tests::{
    found, get_request, got, scanned, scanned_record,
};
use crate::controller::lead::session_manager::tests::{close_session, create_session};
use crate::controller::lead::tests::shadow_of;
use crate::controller::statemachine::tests::{control_entry, write_entry};
use crate::db::kvstore::BATCH_GET_NEW_ITER;
use crate::db::kvstore::GetBuf;
use crate::db::kvstore::tests::{kv_metric, metric};
use crate::db::kvstore::{Factory, FactoryOptions, StoreEnv};
use crate::db::tests::{Logs, feature_enable, get_value, index, put, put_raw, puts};
use crate::db::{NoOpCallback, Rejection, read_checkpoint};
use crate::rpc::rpc_provider::tests::FakeReplicationRpc;
use crate::wal::READ_NEXT;
use crate::wal::codec::Codec;

pub(crate) const NAMESPACE: &str = "default";
pub(crate) const SHARD: i64 = 1;

#[test]
fn test_leader_controller_not_initialized() {
    simulate(async |env| {
        let lc = env.open().await;
        assert_eq!(lc.term(), INVALID_TERM);
        assert_eq!(lc.status(), ServingStatus::NOT_MEMBER);
        let err = write(&lc, "a").await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        assert_eq!(err.to_string(), "oxia: node is not leader");
        let err = read_all(&lc, vec![get_value("a")]).await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        lc.sync().await.unwrap();
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_no_fencing() {
    simulate(async |env| {
        let lc = env.open().await;
        let err = become_leader(&lc, 1, 1, &[]).await.unwrap_err();
        assert!(
            matches!(
                err,
                LeaderError::InvalidStatus {
                    status: ServingStatus::NOT_MEMBER
                }
            ),
            "{err}"
        );
        assert_eq!(err.to_string(), "oxia: invalid status");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_rf1() {
    simulate(async |env| {
        let lc = env.open().await;
        let response = new_term(&lc, 1).await.unwrap();
        assert_eq!(head(&response), (INVALID_TERM, INVALID_OFFSET));
        assert_eq!(response.commit_offset, Some(INVALID_OFFSET));
        assert_eq!(lc.status(), ServingStatus::FENCED);

        become_leader(&lc, 1, 1, &[]).await.unwrap();
        assert_eq!(lc.status(), ServingStatus::LEADER);
        assert_eq!(lc.term(), 1);
        assert_eq!(lc.wal.last_offset(), INVALID_OFFSET);
        assert_eq!(next_offset(&lc), 0);

        let response = lc.write(puts(vec![put("a", "value-a")])).await.unwrap();
        assert_eq!(response.puts.len(), 1);
        assert_eq!(response.puts[0].status, Status::OK);
        let version = response.puts[0].version.as_option().unwrap();
        assert_eq!(version.version_id, 0);
        assert_ne!(version.created_timestamp, 0);
        assert_eq!(version.created_timestamp, version.modified_timestamp);
        let results = read_all(&lc, vec![get_value("a")]).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].status, Status::OK);
        assert_eq!(results[0].value.as_deref(), Some(&b"value-a"[..]));
        assert_eq!(lc.commit_offset(), 0);

        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 0));
        assert_eq!(lc.term(), 2);
        assert_eq!(lc.status(), ServingStatus::FENCED);
        let err = write(&lc, "a").await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        let err = read_all(&lc, vec![get_value("a")]).await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_term_persistent() {
    simulate(async |env| {
        let lc = env.open().await;
        let response = new_term(&lc, 5).await.unwrap();
        assert_eq!(head(&response), (INVALID_TERM, INVALID_OFFSET));
        assert_eq!(lc.term(), 5);
        assert_eq!(lc.status(), ServingStatus::FENCED);
        lc.close().await.unwrap();

        let lc = env.open().await;
        assert_eq!(lc.term(), 5);
        assert_eq!(lc.status(), ServingStatus::FENCED);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_fence_term() {
    simulate(async |env| {
        env.update_term(5).await;
        let lc = env.open().await;
        assert_eq!(lc.term(), 5);
        assert_eq!(lc.status(), ServingStatus::FENCED);

        let err = new_term(&lc, 4).await.unwrap_err();
        assert!(
            matches!(
                err,
                LeaderError::InvalidTerm {
                    term: 4,
                    current: 5
                }
            ),
            "{err}"
        );
        assert_eq!(err.to_string(), "oxia: invalid term");
        assert_eq!(lc.status(), ServingStatus::FENCED);

        let response = new_term(&lc, 5).await.unwrap();
        assert_eq!(head(&response), (INVALID_TERM, INVALID_OFFSET));
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_term() {
    simulate(async |env| {
        env.update_term(5).await;
        let lc = env.open().await;
        for term in [4, 6] {
            let err = become_leader(&lc, term, 1, &[]).await.unwrap_err();
            assert!(matches!(err, LeaderError::InvalidTerm { .. }), "{err}");
        }
        become_leader(&lc, 5, 1, &[]).await.unwrap();
        assert_eq!(lc.status(), ServingStatus::LEADER);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_new_term_rejects_the_term_it_leads() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();

        let err = new_term(&lc, 1).await.unwrap_err();
        assert!(
            matches!(
                err,
                LeaderError::InvalidStatus {
                    status: ServingStatus::LEADER
                }
            ),
            "{err}"
        );
        assert_eq!(lc.status(), ServingStatus::LEADER);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_new_term_rejects_unsupported_feature() {
    simulate(async |env| {
        let lc = env.open().await;
        let request = NewTermRequest {
            shard: SHARD,
            term: 1,
            options: NewTermOptions {
                features: vec![EnumValue::from(999)],
                ..NewTermOptions::default()
            }
            .into(),
            ..NewTermRequest::default()
        };
        let err = new_term_with(&lc, &request).await.unwrap_err();
        assert!(
            matches!(&err, LeaderError::UnsupportedFeatures { term: 1, features } if *features == [EnumValue::from(999)]),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "term 1 pins features [Unknown(999)] not supported by this binary: oxia: unsupported \
             features"
        );
        assert_eq!(lc.term(), INVALID_TERM);
        assert_eq!(lc.status(), ServingStatus::NOT_MEMBER);

        let request = NewTermRequest {
            shard: SHARD,
            term: 1,
            options: NewTermOptions {
                enable_notifications: true,
                features: vec![Feature::FEATURE_DB_CHECKSUM.into()],
                ..NewTermOptions::default()
            }
            .into(),
            ..NewTermRequest::default()
        };
        let response = new_term_with(&lc, &request).await.unwrap();
        assert!(response.features_enabled.is_empty());
        assert_eq!(lc.status(), ServingStatus::FENCED);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_new_term_records_its_options() {
    simulate(async |env| {
        let lc = env.open().await;
        let request = NewTermRequest {
            shard: SHARD,
            term: 1,
            options: NewTermOptions {
                enable_notifications: false,
                features: vec![EnumValue::from(Feature::FEATURE_DB_CHECKSUM)],
                ..NewTermOptions::default()
            }
            .into(),
            ..NewTermRequest::default()
        };
        new_term_with(&lc, &request).await.unwrap();
        let (term, options) = lc.db().unwrap().read_term().await.unwrap();
        assert_eq!(term, 1);
        assert!(!options.notifications_enabled);
        assert_eq!(
            options.features,
            [EnumValue::from(Feature::FEATURE_DB_CHECKSUM)]
        );
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_rejects_missing_enabled_feature() {
    simulate(async |env| {
        let feature = Feature::FEATURE_DB_CHECKSUM;
        env.update_term(1).await;
        env.apply(&control_entry(0, feature_enable(&[feature])))
            .await;
        let lc = env.open().await;
        let response = new_term(&lc, 1).await.unwrap();
        assert_eq!(response.features_enabled, [EnumValue::from(feature)]);

        let err = become_leader(&lc, 1, 1, &[]).await.unwrap_err();
        assert!(
            matches!(&err, LeaderError::MissingFeatures { term: 1, features } if *features == [EnumValue::from(feature)]),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "cannot lead term 1: features [FEATURE_DB_CHECKSUM] are enabled in the database \
             but not supported by the whole ensemble: oxia: unsupported features"
        );
        assert_eq!(lc.status(), ServingStatus::FENCED);
        assert!(lc.state.borrow().leading.is_none());

        become_leader(&lc, 1, 1, &[feature]).await.unwrap();
        assert_eq!(lc.status(), ServingStatus::LEADER);
        lc.close().await.unwrap();
    });
}

/// The entries that the log holds past the database's commit offset are
/// committed by an entry of the new term, then applied, before the leader
/// serves.
#[test]
fn test_leader_controller_become_leader_commits_earlier_terms_without_followers() {
    simulate(async |env| {
        env.append_writes(0..3).await;
        let lc = env.open().await;
        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 2));
        assert_eq!(response.commit_offset, Some(INVALID_OFFSET));

        become_leader(&lc, 2, 1, &[]).await.unwrap();
        assert_eq!(lc.wal.last_offset(), 3);
        let mut buf = Vec::new();
        let mut reader = lc.wal.reader(2).unwrap();
        let record = reader.read_next(&mut buf).await.unwrap();
        let entry = LogEntryView::decode_view(record.payload).unwrap();
        assert_eq!((entry.term, entry.offset, entry.value), (2, 3, NO_OP_VALUE));

        assert_eq!(lc.db().unwrap().read_commit_offset().await.unwrap(), 3);
        assert_eq!(lc.applied_offset.get(), 3);
        assert_eq!(next_offset(&lc), 4);
        for key in ["key-0", "key-1", "key-2"] {
            let results = read_all(&lc, vec![get_value(key)]).await.unwrap();
            assert_eq!(results.len(), 1);
            assert_eq!(results[0].status, Status::OK, "{key}");
            assert_eq!(results[0].value.as_deref(), Some(&b"v"[..]));
        }

        let response = new_term(&lc, 3).await.unwrap();
        assert_eq!(head(&response), (2, 3));
        assert_eq!(response.commit_offset, Some(3));
        lc.close().await.unwrap();
    });
}

/// A database that holds a prefix of the log gets only the entries after its
/// commit offset: those it holds aren't applied again.
#[test]
fn test_leader_controller_become_leader_applies_after_the_database_commit_offset() {
    simulate(async |env| {
        env.append_writes(0..4).await;
        for offset in 0..2 {
            let request = puts(vec![put(format!("key-{offset}"), "v")]);
            env.apply(&write_entry(offset, request)).await;
        }
        let lc = env.open().await;
        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 3));
        assert_eq!(response.commit_offset, Some(1));

        become_leader(&lc, 2, 1, &[]).await.unwrap();
        assert_eq!(lc.db().unwrap().read_commit_offset().await.unwrap(), 4);
        for (offset, key) in ["key-0", "key-1", "key-2", "key-3"].into_iter().enumerate() {
            let found = get(&lc.db().unwrap(), key).await;
            let version = found.version.as_option().unwrap();
            assert_eq!(version.version_id, offset as i64, "{key}");
            assert_eq!(version.modifications_count, 0, "{key}");
        }
        lc.close().await.unwrap();
    });
}

/// A leader whose log is committed has no entry to append for its term.
#[test]
fn test_leader_controller_become_leader_with_a_committed_wal() {
    simulate(async |env| {
        env.append_writes(0..3).await;
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        lc.close().await.unwrap();

        let lc = env.open().await;
        new_term(&lc, 3).await.unwrap();
        become_leader(&lc, 3, 1, &[]).await.unwrap();
        assert_eq!(lc.wal.last_offset(), 3);
        assert_eq!(next_offset(&lc), 4);
        lc.close().await.unwrap();
    });
}

/// A leader seeded from a snapshot has an empty log, and a database at the
/// offset of the snapshot: its entries continue after it.
#[test]
fn test_leader_controller_become_leader_with_empty_wal_after_snapshot() {
    simulate(async |env| {
        env.apply(&write_entry(9, puts(vec![put("a", "0")]))).await;
        let lc = env.open().await;
        let response = new_term(&lc, 1).await.unwrap();
        assert_eq!(head(&response), (INVALID_TERM, 9));
        assert_eq!(response.commit_offset, Some(9));

        become_leader(&lc, 1, 1, &[]).await.unwrap();
        assert_eq!(lc.wal.last_offset(), INVALID_OFFSET);
        assert_eq!(next_offset(&lc), 10);
        let request = CreateSessionRequest {
            shard: SHARD,
            session_timeout_ms: 5_000,
            ..CreateSessionRequest::default()
        };
        let bytes = request.encode_to_vec();
        let view = CreateSessionRequestView::decode_view(&bytes).unwrap();
        assert_eq!(lc.create_session(&view).await.unwrap().session_id, 10);
        assert_eq!(lc.db().unwrap().read_commit_offset().await.unwrap(), 10);

        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 10));
        assert_eq!(
            response.commit_offset,
            Some(10),
            "the entry of the term it led"
        );
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_fails_when_the_wal_entries_cant_be_applied() {
    simulate(async |env| {
        let mut entry = write_entry(0, puts(vec![put("a", "0")]));
        entry.value = vec![0xff];
        env.append(&entry).await;
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();

        let err = become_leader(&lc, 2, 1, &[]).await.unwrap_err();
        assert!(
            matches!(err, LeaderError::Apply(StateMachineError::InvalidEntry(_))),
            "{err}"
        );
        assert_eq!(lc.status(), ServingStatus::FENCED);
        assert!(lc.state.borrow().leading.is_none());
        lc.close().await.unwrap();
    });
}

/// A session whose record doesn't decode fails the leader, which stays
/// fenced.
#[test]
fn test_leader_controller_become_leader_fails_on_a_session_that_does_not_decode() {
    simulate(async |env| {
        let db = env.open_db().await;
        put_raw(&db, b"__oxia/session/0000000000000001", &[0xff]).await;
        db.close().await.unwrap();
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();

        let err = become_leader(&lc, 1, 1, &[]).await.unwrap_err();
        assert!(
            matches!(err, LeaderError::Db(DbError::CorruptedRecord { .. })),
            "{err}"
        );
        assert_eq!(lc.status(), ServingStatus::FENCED);
        lc.close().await.unwrap();
    });
}

/// The leader proposes the deletion of the ephemeral records of a session
/// that is gone: when the log fails it, it only logs it.
#[test]
fn test_leader_controller_become_leader_logs_a_failed_delete_of_orphaned_ephemerals() {
    let mut logs = Vec::new();
    for n in 1..=30 {
        logs.extend(capture_logs(|| {
            simulate(async |env| {
                let db = Db::open(&env.kv, NAMESPACE, SHARD, Some(Encoder::Natural));
                let db = db.await.unwrap();
                let entry = StorageEntry {
                    session_id: Some(1),
                    ..StorageEntry::default()
                };
                put_raw(&db, b"e", &entry.encode_to_vec()).await;
                put_raw(&db, &shadow_of(1, b"e"), &[]).await;
                db.close().await.unwrap();
                let lc = env.open_with(Encoder::Natural).await;
                new_term(&lc, 1).await.unwrap();
                env.fs.fail_at(n);
                let _ = become_leader(&lc, 1, 1, &[]).await;
                env.fs.stop_failing();
                let _ = lc.close().await;
            });
        }));
    }
    let failed = "Failed to delete the ephemeral records of sessions that are gone";
    assert!(logs.iter().any(|line| line.contains(failed)));
}

/// A leader that fails to lead, here as the log fails, stops the term it
/// started and stays fenced: a later call leads it. Not in the Go tests.
#[test]
fn test_leader_controller_become_leader_failure_stops_the_term() {
    let mut failed = 0;
    for n in 1..=30 {
        simulate(async |env| {
            env.append_writes(0..3).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();
            env.fs.fail_at(n);
            let led = become_leader(&lc, 2, 1, &[Feature::FEATURE_DB_CHECKSUM]).await;
            env.fs.stop_failing();
            if led.is_err() {
                failed += 1;
                assert_eq!(lc.status(), ServingStatus::FENCED);
                assert!(lc.state.borrow().leading.is_none());
            }
            let _ = lc.close().await;
        });
    }
    assert!(failed > 0);
}

#[test]
fn test_leader_controller_write() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();

        for (key, version_id) in [("a", 0), ("b", 1)] {
            let response = write(&lc, key).await.unwrap();
            assert_eq!(response.puts.len(), 1);
            let put = &response.puts[0];
            assert_eq!(put.status, Status::OK);
            let version = put.version.as_option().unwrap();
            assert_eq!(version.version_id, version_id);
            assert_ne!(version.created_timestamp, 0);
            assert_eq!(version.created_timestamp, version.modified_timestamp);
        }
        for key in ["a", "b"] {
            let found = read_all(&lc, vec![get_value(key)]).await.unwrap();
            assert_eq!(found.len(), 1);
            assert_eq!(found[0].status, Status::OK, "{key}");
            assert_eq!(found[0].value.as_deref(), Some(key.as_bytes()));
        }
        assert_eq!(lc.applied_offset.get(), 1);

        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 1));
        assert_eq!(lc.status(), ServingStatus::FENCED);
        let err = write(&lc, "c").await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_rejected_write() {
    simulate(async |env| {
        let sequential_put = |deltas: &[u64]| {
            let mut put = put("s", "s");
            put.partition_key = Some("s".into());
            put.sequence_key_delta = deltas.to_vec();
            puts(vec![put])
        };
        for (offset, request) in [
            sequential_put(&[1, 1]),
            sequential_put(&[1]),
            puts(vec![put("b", "b")]),
        ]
        .into_iter()
        .enumerate()
        {
            env.append(&write_entry(offset as i64, request)).await;
        }
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        let higher = GetRequest {
            key: "s-".into(),
            comparison_type: KeyComparisonType::HIGHER.into(),
            ..GetRequest::default()
        };
        let results = read_all(&lc, vec![get_value("b"), higher]).await.unwrap();
        assert_eq!(results[0].status, Status::OK);
        assert_eq!(results[0].value.as_deref(), Some(&b"b"[..]));
        assert_eq!(
            results[1].key.as_deref(),
            Some(&b"s-00000000000000000001-00000000000000000001"[..])
        );

        let err = lc.write(sequential_put(&[1])).await.unwrap_err();
        assert!(
            matches!(
                err,
                LeaderError::Db(DbError::WriteRejected(Rejection::InvalidSequentialKey(_)))
            ),
            "{err}"
        );
        assert_eq!(lc.db().unwrap().read_commit_offset().await.unwrap(), 4);
        assert_eq!(lc.applied_offset.get(), 4);
        write(&lc, "c").await.unwrap();
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_write_larger_than_wal_segment() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let large = || puts(vec![put("large", vec![0; 256 * 1024])]);

        for key in ["a", "b"] {
            let err = lc.write(large()).await.unwrap_err();
            assert!(
                matches!(err, LeaderError::EntryTooLarge { max, .. } if max == lc.wal.max_entry_size()),
                "{err}"
            );
            assert!(
                err.to_string()
                    .ends_with(": invalid argument: entry too large"),
                "{err}"
            );
            assert_eq!(write(&lc, key).await.unwrap().puts[0].status, Status::OK);
        }
        let gets = vec![
            GetRequest {
                key: "large".into(),
                ..GetRequest::default()
            },
            get_value("a"),
            get_value("b"),
        ];
        let results = read_all(&lc, gets).await.unwrap();
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].status, Status::KEY_NOT_FOUND);
        assert_eq!(results[1].value.as_deref(), Some(&b"a"[..]));
        assert_eq!(results[2].value.as_deref(), Some(&b"b"[..]));

        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 1));
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_feature_enable_is_first_entry_of_term() {
    simulate(async |env| {
        let checksum = Feature::FEATURE_DB_CHECKSUM;
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        write(&lc, "k1").await.unwrap();

        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[checksum]).await.unwrap();
        write(&lc, "k2").await.unwrap();
        assert!(lc.db().unwrap().features().contains(checksum));

        let response = new_term(&lc, 3).await.unwrap();
        assert_eq!(response.features_enabled, [EnumValue::from(checksum)]);
        become_leader(&lc, 3, 1, &[checksum]).await.unwrap();
        write(&lc, "k3").await.unwrap();

        let entries = entries(&lc).await;
        let terms: Vec<_> = entries.iter().map(|entry| entry.term).collect();
        assert_eq!(terms, [1, 2, 2, 3]);
        let values: Vec<_> = entries
            .iter()
            .map(|entry| LogEntryValue::decode_from_slice(&entry.value).unwrap())
            .collect();
        assert!(matches!(
            values[0].value,
            Some(log_entry_value::Value::Requests(_))
        ));
        let Some(log_entry_value::Value::ControlRequest(control)) = &values[1].value else {
            panic!("{:?}", values[1]);
        };
        let Some(control_request::Value::FeatureEnable(enable)) = &control.value else {
            panic!("{control:?}");
        };
        assert_eq!(enable.features, [EnumValue::from(checksum)]);
        assert!(matches!(
            values[2].value,
            Some(log_entry_value::Value::Requests(_))
        ));
        assert!(matches!(
            values[3].value,
            Some(log_entry_value::Value::Requests(_))
        ));
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_concurrent_write() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let writes: Vec<_> = (0..10)
            .map(|i| {
                let lc = Rc::clone(&lc);
                env.runtime.spawn(async move {
                    let response = write(&lc, &format!("key-{i}")).await.unwrap();
                    response.puts[0].version.version_id
                })
            })
            .collect();
        let mut versions = Vec::new();
        for write in writes {
            versions.push(write.await);
        }
        versions.sort_unstable();
        assert_eq!(versions, (0..10).collect::<Vec<_>>());
        assert_eq!(lc.applied_offset.get(), 9);
        lc.close().await.unwrap();
    });
}

/// A committed entry that keeps failing to apply holds back the next ones until
/// the end of the term, when they fail: the next leader applies them, from the
/// log. Closing the leader stops the retries too.
#[test]
fn test_leader_controller_failed_apply_until_new_term() {
    for value in [
        // An unsupported feature, which the database refuses
        LogEntryValue {
            value: feature_enable_values(&[EnumValue::from(999)]).into(),
            ..LogEntryValue::default()
        }
        .encode_to_vec(),
        // No request
        LogEntryValue::default().encode_to_vec(),
        // Not a value
        vec![0xff],
    ] {
        simulate(async |env| {
            let lc = env.open().await;
            new_term(&lc, 1).await.unwrap();
            become_leader(&lc, 1, 1, &[]).await.unwrap();
            let (failed, mut failure) = oneshot::channel();
            let (next, mut next_failure) = oneshot::channel();
            lc.propose(|_| value.clone(), Some(failed)).await.unwrap();
            let request = LogEntryValue {
                value: WriteRequests {
                    writes: vec![puts(vec![put("a", "0")])],
                    ..WriteRequests::default()
                }
                .into(),
                ..LogEntryValue::default()
            };
            lc.propose(|_| request.encode_to_vec(), Some(next))
                .await
                .unwrap();
            lc.sync().await.unwrap();

            env.runtime.sleep(Duration::from_secs(1)).await;
            assert!(failure.try_recv().is_err());
            assert!(next_failure.try_recv().is_err());
            assert_eq!(lc.applied_offset.get(), INVALID_OFFSET);

            new_term(&lc, 2).await.unwrap();
            let err = failure.await.unwrap().unwrap_err();
            assert!(
                matches!(err, LeaderError::NotApplied { offset: 0 }),
                "{err}"
            );
            let err = next_failure.await.unwrap().unwrap_err();
            assert!(
                matches!(err, LeaderError::NotApplied { offset: 1 }),
                "{err}"
            );
            assert_eq!(
                err.to_string(),
                "oxia: the term ended before applying the entry 1: oxia: resource unavailable"
            );
            assert_eq!(lc.applied_offset.get(), INVALID_OFFSET);
            Rc::into_inner(lc).unwrap().close().await.unwrap();
        });
    }
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let (failed, failure) = oneshot::channel();
        lc.propose(|_| vec![0xff], Some(failed)).await.unwrap();
        lc.sync().await.unwrap();
        env.runtime.sleep(Duration::from_secs(1)).await;
        Rc::into_inner(lc).unwrap().close().await.unwrap();
        let err = failure.await.unwrap().unwrap_err();
        assert!(
            matches!(err, LeaderError::NotApplied { offset: 0 }),
            "{err}"
        );
    });
    simulate(async |env| {
        let lc = env.leader(1).await;
        let value = "v".repeat(1024);
        for i in 0..200 {
            lc.write(puts(vec![put(format!("k{i:03}"), &value)]))
                .await
                .unwrap();
        }
        lc.close().await.unwrap();
        let env = env.cold();
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        let (b, mut b_failure) = oneshot::channel();
        let (c, mut c_failure) = oneshot::channel();
        let value = write_entry_value(puts(vec![put("k100", "b")]));
        lc.propose(|_| value, Some(b)).await.unwrap();
        let value = write_entry_value(puts(vec![put("c", "c")]));
        lc.propose(|_| value, Some(c)).await.unwrap();
        lc.sync().await.unwrap();
        let (ops, applied_offset) = (env.fs.ops(), lc.applied_offset.get());
        env.fs.fail_at(1);
        env.runtime.sleep(Duration::from_millis(10)).await;
        env.fs.stop_failing();
        assert!(env.fs.ops() > ops);
        assert!(b_failure.try_recv().is_err());
        assert!(c_failure.try_recv().is_err());
        assert_eq!(lc.applied_offset.get(), applied_offset);

        new_term(&lc, 3).await.unwrap();
        let err = b_failure.await.unwrap().unwrap_err();
        assert!(matches!(err, LeaderError::NotApplied { .. }), "{err}");
        let err = c_failure.await.unwrap().unwrap_err();
        assert!(matches!(err, LeaderError::NotApplied { .. }), "{err}");
        become_leader(&lc, 3, 1, &[]).await.unwrap();
        assert_eq!(read_value(&lc, "k100").await, Some(b"b".to_vec()));
        assert_eq!(read_value(&lc, "c").await, Some(b"c".to_vec()));
        assert_eq!(lc.commit_offset(), lc.wal.last_offset());
        assert_eq!(
            lc.db().unwrap().read_commit_offset().await.unwrap(),
            lc.wal.last_offset()
        );
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_logs_a_failed_apply() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let lc = env.open().await;
            new_term(&lc, 1).await.unwrap();
            become_leader(&lc, 1, 1, &[]).await.unwrap();
            let (failed, failure) = oneshot::channel();
            lc.propose(|_| LogEntryValue::default().encode_to_vec(), Some(failed))
                .await
                .unwrap();
            lc.sync().await.unwrap();
            env.runtime.sleep(Duration::from_secs(1)).await;
            Rc::into_inner(lc).unwrap().close().await.unwrap();
            failure.await.unwrap().unwrap_err();
        });
    });
    let retries = logs
        .iter()
        .filter(|line| {
            line.starts_with(
                "ERROR oxia_dataserver::controller::lead::leader_controller: Failed to apply \
                 a committed entry, retrying namespace=\"default\" shard=1 term=1 offset=0 \
                 error=unknown proposal type retry_after=",
            )
        })
        .count();
    assert!(retries > 1, "{logs:#?}");
}

#[test]
fn test_leader_controller_retries_failed_apply() {
    let checksum = [Feature::FEATURE_DB_CHECKSUM];
    retries_each_failure(async |env, n| {
        let lc = env.open().await;
        new_term_with_features(&lc, 1, &checksum).await;
        become_leader(&lc, 1, 1, &checksum).await.unwrap();
        let lc = env.reopen_cold(lc).await;
        new_term_with_features(&lc, 2, &checksum).await;
        let request = BecomeLeaderRequest {
            features_supported: checksum.iter().map(|f| (*f).into()).collect(),
            ..become_leader_request(2, 2, &[("f1", INVALID_TERM, INVALID_OFFSET)])
        };
        become_leader_with(&lc, &request).await.unwrap();

        let ops = env.fs.ops();
        env.fs.fail_at(n);
        let written = write(&lc, "k100").await;
        env.fs.stop_failing();
        let failed = env.fs.ops() - ops >= n;
        if written.is_ok() {
            write(&lc, "k101").await.unwrap();
            let follower = env.follower_db(&lc, "f1").await;
            env.assert_same_as(&lc, &follower).await;
            new_term_with_features(&lc, 3, &checksum).await;
            become_leader(&lc, 3, 1, &checksum).await.unwrap();
            env.assert_same_as(&lc, &follower).await;
            follower.close().await.unwrap();
        }
        let _ = Rc::into_inner(lc).unwrap().close().await;
        (failed, written.is_ok())
    });
}

#[test]
fn test_leader_controller_retries_failed_apply_from_wal() {
    retries_each_failure(async |env, n| {
        let lc = env.leader(1).await;
        let session = create_session(&lc, 60_000).await.unwrap();
        let lc = env.reopen_cold(lc).await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();

        let ops = env.fs.ops();
        env.fs.fail_at(n);
        let request = PutRequest {
            sequence_key_delta: vec![1],
            partition_key: Some("x".into()),
            session_id: Some(session),
            ..put("k100", "s")
        };
        let written = lc.write(puts(vec![request])).await;
        env.fs.stop_failing();
        let failed = env.fs.ops() - ops >= n;
        if let Ok(response) = &written {
            assert_eq!(
                response.puts[0].key.as_deref(),
                Some(format!("k100-{:020}", 1).as_bytes())
            );
        }
        let _ = Rc::into_inner(lc).unwrap().close().await;
        (failed, written.is_ok())
    });
}

#[test]
fn test_leader_controller_retries_failed_apply_past_wal_retention() {
    simulate(async |env| {
        let options = wal::FactoryOptions {
            base_dir: "wal".into(),
            log: wal::Options {
                segment_size: 128 * 1024,
                sync_data: true,
            },
            trimmer: wal::TrimmerOptions {
                retention: Duration::from_secs(3600),
                check_interval: Duration::from_millis(10),
            },
        };
        let env = Env {
            wal: wal::Factory::new(env.fs.clone(), env.runtime.clone(), options),
            ..env
        };
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        write(&lc, "b").await.unwrap();

        let failing = Failing::enable(BATCH_GET_NEW_ITER);
        let c = env.runtime.spawn({
            let lc = Rc::clone(&lc);
            async move { write(&lc, "c").await }
        });
        let d = env.runtime.spawn({
            let lc = Rc::clone(&lc);
            async move { write(&lc, "d").await }
        });
        env.eventually(|| quorum_commit_offset(&lc) == 3).await;

        env.runtime.sleep(Duration::from_secs(2 * 3600)).await;
        env.eventually(|| lc.wal.first_offset() > 0).await;
        assert_eq!(lc.wal.first_offset(), 1);
        assert_eq!(lc.commit_offset(), 1);

        drop(failing);
        c.await.unwrap();
        d.await.unwrap();
        assert_eq!(read_value(&lc, "c").await, Some(b"c".to_vec()));
        assert_eq!(read_value(&lc, "d").await, Some(b"d".to_vec()));

        env.eventually(|| lc.wal.first_offset() == 3).await;
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_retries_failed_apply_when_the_wal_cant_be_read() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            let unreadable = Failing::enable(READ_NEXT);
            let failing = Failing::enable(BATCH_GET_NEW_ITER);
            let written = env.runtime.spawn({
                let lc = Rc::clone(&lc);
                async move { write(&lc, "a").await }
            });
            env.runtime.sleep(Duration::from_secs(1)).await;
            drop(failing);
            env.runtime.sleep(Duration::from_secs(1)).await;
            assert_eq!(lc.commit_offset(), INVALID_OFFSET);

            drop(unreadable);
            written.await.unwrap();
            assert_eq!(read_value(&lc, "a").await, Some(b"a".to_vec()));
            lc.close().await.unwrap();
        });
    });
    assert!(
        logs.iter().any(
            |line| line.contains("Failed to apply a committed entry, retrying")
                && line.contains("failed to read wal entry")
        ),
        "{logs:#?}"
    );
}

fn retries_each_failure(test: impl AsyncFn(&Env, u64) -> (bool, bool)) {
    let mut retried = 0;
    for n in 1.. {
        let (mut failed, mut written) = (false, false);
        let logs = capture_logs(|| {
            (failed, written) = simulate(async |env| test(&env, n).await);
        });
        if logs
            .iter()
            .any(|line| line.contains("Failed to apply a committed entry, retrying"))
        {
            assert!(written, "{n}: the write of a retried entry failed");
            retried += 1;
        }
        if !failed {
            break;
        }
    }
    assert!(retried > 0);
}

/// A write that fails at each operation of the log, as it rolls its segment
/// The entries that the term ended before applying fail. Not in the Go tests.
#[test]
fn test_leader_controller_new_term_fails_the_entries_not_applied() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let (answer, answered) = oneshot::channel();
        let request = write_entry_value(puts(vec![put("a", "0")]));
        lc.propose(|_| request, Some(answer)).await.unwrap();
        new_term(&lc, 2).await.unwrap();
        let err = answered.await.unwrap().unwrap_err();
        assert!(
            matches!(err, LeaderError::NotApplied { offset: 0 }),
            "{err}"
        );
        lc.close().await.unwrap();
    });
}

/// A write that fails at each operation of the log, as it rolls its segment
/// over, fails. Not in the Go tests.
#[test]
fn test_leader_controller_write_fails_when_the_log_fails() {
    let value = "v".repeat(1024);
    let mut failed = 0;
    for n in 1..=10 {
        simulate(async |env| {
            let lc = env.leader(1).await;
            let request = |i: usize| puts(vec![put(format!("k{i:03}"), &value)]);
            for i in 0..120 {
                lc.write(request(i)).await.unwrap();
            }
            env.fs.fail_at(n);
            for i in 120..140 {
                if lc.write(request(i)).await.is_err() {
                    failed += 1;
                    break;
                }
            }
            env.fs.stop_failing();
            let _ = lc.close().await;
        });
    }
    assert!(failed > 0);
}

/// Not in the Go tests.
#[test]
fn test_leader_controller_propose_record_checksum() {
    simulate(async |env| {
        let lc = env.open().await;
        let checksum = [Feature::FEATURE_DB_CHECKSUM];
        new_term_with_features(&lc, 1, &checksum).await;
        become_leader(&lc, 1, 1, &checksum).await.unwrap();
        write(&lc, "a").await.unwrap();
        let db = lc.db().unwrap();
        let before = db.checksum();
        assert!(!before.is_zero());

        lc.propose_record_checksum().await;
        let entries = entries(&lc).await;
        let last = entries.last().unwrap();
        let value = LogEntryValue::decode_from_slice(&last.value).unwrap();
        let Some(log_entry_value::Value::ControlRequest(request)) = value.value else {
            panic!("{value:?}");
        };
        assert!(matches!(
            request.value,
            Some(control_request::Value::RecordChecksum(_))
        ));
        assert_eq!(db.read_commit_offset().await.unwrap(), last.offset);
        assert_eq!(db.checksum(), before);
        drop(db);
        lc.close().await.unwrap();
    });
}

/// Not in the Go tests.
#[test]
fn test_leader_controller_propose_record_checksum_logs_a_failure() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let lc = env.open().await;
            new_term(&lc, 1).await.unwrap();
            lc.propose_record_checksum().await;
            lc.close().await.unwrap();
        });
    });
    assert!(
        logs.iter().any(|line| line
            == "WARN oxia_dataserver::controller::lead::leader_controller: Failed to record \
                checksum namespace=\"default\" shard=1 term=1 error=oxia: node is not leader"),
        "{logs:#?}"
    );
}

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
        assert_eq!(lc.status(), ServingStatus::NOT_MEMBER);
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
        assert_eq!(lc.status(), ServingStatus::NOT_MEMBER);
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
        assert_eq!(lc.status(), ServingStatus::NOT_MEMBER);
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
    let mut failed = 0;
    for n in 1..=20 {
        simulate(async |env| {
            let lc = env.leader(1).await;
            write(&lc, "a").await.unwrap();
            env.fs.fail_at(n);
            let result = delete_shard(&lc, 1).await;
            env.fs.stop_failing();
            assert_eq!(lc.status(), ServingStatus::NOT_MEMBER);
            if let Err(LeaderError::Wal(_)) = result {
                failed += 1;
            }
        });
    }
    assert!(failed > 0);
}

#[test]
fn test_leader_controller_write_fails_when_the_wal_append_fails() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        env.fs.fail_at(1);
        let err = write(&lc, "a").await.unwrap_err();
        env.fs.stop_failing();
        assert!(matches!(err, LeaderError::Wal(_)), "{err}");
        let _ = lc.close().await;
    });
}

#[test]
fn test_leader_controller_is_feature_enabled() {
    simulate(async |env| {
        let lc = env.open().await;
        assert!(!lc.is_feature_enabled(Feature::FEATURE_DB_CHECKSUM));
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[Feature::FEATURE_DB_CHECKSUM])
            .await
            .unwrap();
        env.eventually(|| lc.is_feature_enabled(Feature::FEATURE_DB_CHECKSUM))
            .await;
        assert!(!lc.is_feature_enabled(Feature::FEATURE_UNKNOWN));
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_is_feature_enabled_no_features() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        assert!(!lc.is_feature_enabled(Feature::FEATURE_DB_CHECKSUM));
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_get_status() {
    simulate(async |env| {
        let lc = env.open().await;
        let status = lc.get_status().await;
        assert_eq!(
            (status.head_offset, status.commit_offset),
            (INVALID_OFFSET, INVALID_OFFSET)
        );
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        write(&lc, "a").await.unwrap();
        write(&lc, "b").await.unwrap();

        let status = lc.get_status().await;
        assert_eq!(status.term, 2);
        assert_eq!(status.status, ServingStatus::LEADER);
        assert_eq!(status.head_offset, 1);
        assert_eq!(status.commit_offset, 1);
        let stats = status.shard_stats.as_option().unwrap();
        assert!(stats.db_size_bytes > 0);
        assert_eq!(stats.write_ops_total, 2);
        lc.close().await.unwrap();
    });
}

/// A closed shard reports its status without the statistics of a database,
/// and refuses its deletion.
#[test]
fn test_leader_controller_get_status_and_delete_shard_once_closed() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.close().await.unwrap();
        let status = lc.get_status().await;
        assert!(status.shard_stats.as_option().is_none());
        let request = DeleteShardRequestView {
            namespace: NAMESPACE.as_bytes(),
            shard: SHARD,
            term: 1,
            ..DeleteShardRequestView::default()
        };
        let err = lc.delete_shard(&request).await.unwrap_err();
        assert!(matches!(err, LeaderError::Closed), "{err}");
    });
}

#[test]
fn test_leader_controller_get_status_reports_term_features() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let status = lc.get_status().await;
        assert!(status.term_features.as_option().is_some());
        assert!(status.term_features.features.is_empty());

        let checksum = [Feature::FEATURE_DB_CHECKSUM];
        new_term_with_features(&lc, 2, &checksum).await;
        become_leader(&lc, 2, 1, &checksum).await.unwrap();
        let status = lc.get_status().await;
        assert_eq!(status.term, 2);
        assert_eq!(
            status.term_features.features,
            vec![EnumValue::from(Feature::FEATURE_DB_CHECKSUM)]
        );
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_error_messages() {
    simulate(async |env| {
        let lc = env.open().await;
        let err = LeaderError::from(lc.wal.reader(-5).unwrap_err());
        assert!(matches!(err, LeaderError::Wal(_)), "{err}");
        assert!(err.to_string().starts_with("not found"), "{err}");
        let err = LeaderError::from(DbError::Closed);
        assert_eq!(err.to_string(), "the database is closed");
        let err = LeaderError::from(QuorumAckError::Closed);
        assert_eq!(
            err.to_string(),
            "the tracker of the acknowledgments is closed"
        );
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_logs() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            env.apply(&control_entry(
                0,
                feature_enable(&[Feature::FEATURE_DB_CHECKSUM]),
            ))
            .await;
            let lc = env.open().await;
            let request = NewTermRequest {
                shard: SHARD,
                term: 1,
                options: NewTermOptions {
                    features: vec![EnumValue::from(999)],
                    ..NewTermOptions::default()
                }
                .into(),
                ..NewTermRequest::default()
            };
            new_term_with(&lc, &request).await.unwrap_err();
            new_term(&lc, 1).await.unwrap();
            become_leader(&lc, 1, 1, &[]).await.unwrap_err();
            become_leader(&lc, 1, 1, &[Feature::FEATURE_DB_CHECKSUM])
                .await
                .unwrap();
            delete_shard(&lc, 0).await.unwrap_err();
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();
            become_leader(&lc, 2, 1, &[Feature::FEATURE_DB_CHECKSUM])
                .await
                .unwrap();
            delete_shard(&lc, 2).await.unwrap();
        });
    });
    assert_eq!(
        logs,
        [
            "INFO oxia_dataserver::controller::lead::leader_controller: Created leader controller \
             namespace=\"default\" shard=1 term=-1",
            "WARN oxia_dataserver::controller::lead::leader_controller: Rejecting new term: it \
             pins features not supported by this binary namespace=\"default\" shard=1 term=1 \
             unsupported=[Unknown(999)]",
            "INFO oxia_dataserver::controller::lead::leader_controller: Leader successfully \
             initialized in new term namespace=\"default\" shard=1 term=1 head_term=-1 \
             head_offset=0 commit_offset=0",
            "WARN oxia_dataserver::controller::lead::leader_controller: Refusing to lead: the \
             ensemble does not support features already enabled on the shard \
             namespace=\"default\" shard=1 term=1 missing=[FEATURE_DB_CHECKSUM]",
            "INFO oxia_dataserver::controller::lead::leader_controller: Started leading the shard \
             namespace=\"default\" shard=1 term=1",
            "WARN oxia_dataserver::controller::lead::leader_controller: Invalid term when \
             deleting shard namespace=\"default\" shard=1 term=1 new_term=0",
            "INFO oxia_dataserver::controller::lead::leader_controller: Closed leader controller \
             namespace=\"default\" shard=1",
            "INFO oxia_dataserver::controller::lead::leader_controller: Created leader controller \
             namespace=\"default\" shard=1 term=1",
            "INFO oxia_dataserver::controller::lead::leader_controller: Leader successfully \
             initialized in new term namespace=\"default\" shard=1 term=2 head_term=-1 \
             head_offset=0 commit_offset=0",
            "INFO oxia_dataserver::controller::lead::leader_controller: Started leading the shard \
             namespace=\"default\" shard=1 term=2",
            "INFO oxia_dataserver::controller::lead::leader_controller: Deleting shard \
             namespace=\"default\" shard=1 term=2",
            "INFO oxia_dataserver::controller::lead::leader_controller: Closed leader controller \
             namespace=\"default\" shard=1",
        ]
    );
}

#[test]
fn test_leader_controller_list() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let keys = ["/a", "/b", "/c", "/d"];
        lc.write(puts(keys.iter().map(|key| put(*key, "0")).collect()))
            .await
            .unwrap();

        assert_eq!(list(&lc, "/a", "/c", false).await, ["/a", "/b"]);
        assert!(list(&lc, "/y", "/z", false).await.is_empty());
        assert_eq!(list(&lc, "/a", "/c", true).await, ["/a", "/b", "/c"]);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_range_scan() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let keys = ["/a", "/b", "/c", "/d"];
        lc.write(puts(keys.iter().map(|key| put(*key, "0")).collect()))
            .await
            .unwrap();

        let results = scanned_keys(range_scan(&lc, "/a", "/c", false).await);
        assert_eq!(results, ["/a", "/b"]);
        assert!(range_scan(&lc, "/y", "/z", false).await.is_empty());
        let results = scanned_keys(range_scan(&lc, "/a", "/c", true).await);
        assert_eq!(results, ["/a", "/b", "/c"]);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_close_waits_for_inflight_read() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();

        let (first_started, release_first, first) = blocked_read(&env, &lc);
        let (second_started, release_second, second) = blocked_read(&env, &lc);
        first_started.await.unwrap();
        second_started.await.unwrap();
        let closed = Rc::new(Cell::new(false));
        let close = env.runtime.spawn({
            let (lc, closed) = (Rc::clone(&lc), Rc::clone(&closed));
            async move {
                let result = lc.close().await;
                closed.set(true);
                result
            }
        });
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert!(
            !closed.get(),
            "close returned while two reads were in flight"
        );

        release_first.send(()).unwrap();
        assert_eq!(first.await.unwrap(), 2);
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert!(!closed.get(), "close returned while a read was in flight");

        release_second.send(()).unwrap();
        close.await.unwrap();
        assert_eq!(second.await.unwrap(), 2);
    });
}

#[test]
fn test_leader_controller_read_does_not_wait_for_stalled_append() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.write(puts(vec![put("a", "value-a")])).await.unwrap();

        let turn = lc.proposing.lock().await;
        let stalled = env.runtime.spawn({
            let lc = Rc::clone(&lc);
            async move { lc.write(puts(vec![put("b", "value-b")])).await }
        });
        env.runtime.sleep(Duration::from_millis(100)).await;
        let response = read_one(&lc, get_value("a")).await;
        assert_eq!(response.value, Some(b"value-a".to_vec()));

        let returned = Rc::new(Cell::new(false));
        let new_term = env.runtime.spawn({
            let (lc, returned) = (Rc::clone(&lc), Rc::clone(&returned));
            async move {
                let response = new_term(&lc, 2).await;
                returned.set(true);
                response
            }
        });
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert!(!returned.get());

        drop(turn);
        let response = new_term.await.unwrap();
        assert_eq!(head(&response), (1, 1));
        let _ = stalled.await;
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_rejects_reads_when_not_leader() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();

        let err = read_all(&lc, vec![get_value("a")]).await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        let request = GetSequenceUpdatesRequestView {
            shard: SHARD,
            key: b"a",
            ..GetSequenceUpdatesRequestView::default()
        };
        let err = lc.get_sequence_updates(&request).await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        let err = lc
            .list(&ListRequestView::default(), async |_: &[u8]| Ok(()))
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        let err = lc
            .range_scan(&RangeScanRequestView::default(), async |_: &GetResponse| {
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_read_stops_on_error() {
    fails_at_each_operation(async |lc| {
        read_all(lc, vec![get_value("k100"), get_value("k150")])
            .await
            .map(drop)
    });
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        write(&lc, "b").await.unwrap();
        let request = ReadRequest {
            shard: Some(SHARD),
            gets: vec![get_value("a"), get_value("b")],
            ..ReadRequest::default()
        };
        let bytes = request.encode_to_vec();
        let view = ReadRequestView::decode_view(&bytes).unwrap();
        let mut keys = 0;
        let err = lc
            .read(&view, async |_: &GetResponse| {
                keys += 1;
                Err(LeaderError::Cancelled)
            })
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::Cancelled), "{err}");
        assert_eq!(keys, 1);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_list_stops_on_error() {
    fails_at_each_operation(async |lc| {
        let request = ListRequestView {
            start_inclusive: b"k100",
            end_exclusive: b"k150",
            ..ListRequestView::default()
        };
        lc.list(&request, async |_: &[u8]| Ok(())).await
    });
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        write(&lc, "b").await.unwrap();
        let request = ListRequestView {
            start_inclusive: b"a",
            end_exclusive: b"c",
            ..ListRequestView::default()
        };
        let mut keys = Vec::new();
        let err = lc
            .list(&request, async |key: &[u8]| {
                keys.push(key.to_vec());
                Err(LeaderError::Cancelled)
            })
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::Cancelled), "{err}");
        assert_eq!(keys, [b"a"]);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_range_scan_stops_on_error() {
    fails_at_each_operation(async |lc| {
        let request = RangeScanRequestView {
            start_inclusive: b"k100",
            end_exclusive: b"k150",
            ..RangeScanRequestView::default()
        };
        lc.range_scan(&request, async |_: &GetResponse| Ok(()))
            .await
    });
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        write(&lc, "b").await.unwrap();
        let request = RangeScanRequestView {
            start_inclusive: b"a",
            end_exclusive: b"c",
            ..RangeScanRequestView::default()
        };
        let mut keys = Vec::new();
        let err = lc
            .range_scan(&request, async |record: &GetResponse| {
                keys.push(record.key.clone().unwrap());
                Err(LeaderError::Cancelled)
            })
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::Cancelled), "{err}");
        assert_eq!(keys, [b"a"]);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_logs_requests_at_debug_level() {
    let logs = capture_logs_at(tracing::Level::DEBUG, || {
        simulate(async |env| {
            let lc = env.open().await;
            new_term_with_features(&lc, 1, &[]).await;
            become_leader(&lc, 1, 1, &[]).await.unwrap();
            let (subscription, batches) = env.subscribe(&lc, Some(INVALID_OFFSET));
            write(&lc, "a").await.unwrap();
            env.eventually(|| batches.borrow().len() > 1).await;
            read_all(&lc, vec![get_value("a")]).await.unwrap();
            list(&lc, "", "z", false).await;
            range_scan(&lc, "", "z", false).await;
            drop(subscription);
            lc.close().await.unwrap();
        });
    });
    for message in [
        "Appending proposal to WAL",
        "Got a new list of notification batches",
        "Received read request",
        "Received list request",
        "Received range-scan request",
    ] {
        assert!(
            logs.iter().any(|line| line.contains(message)),
            "{message}: {logs:#?}"
        );
    }
}

fn fails_at_each_operation(read: impl AsyncFn(&Lc) -> Result<(), LeaderError>) {
    let mut failed = 0;
    for n in 1.. {
        let reached = simulate(async |env| {
            let lc = env.cold_leader().await;
            let ops = env.fs.ops();
            env.fs.fail_at(n);
            let result = read(&lc).await;
            env.fs.stop_failing();
            let reached = env.fs.ops() - ops >= n;
            if reached {
                let err = result.unwrap_err();
                assert!(matches!(err, LeaderError::Db(_)), "{n}: {err}");
                failed += 1;
            } else {
                result.unwrap();
            }
            lc.close().await.unwrap();
            reached
        });
        if !reached {
            break;
        }
    }
    assert!(failed > 0);
}

#[test]
fn test_secondary_indices_list() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.write(indexed_puts()).await.unwrap();

        assert_eq!(index_list(&lc, "my-idx", "1", "3").await, ["/b", "/c"]);
        assert!(index_list(&lc, "wrong-idx", "/a", "/d").await.is_empty());

        lc.write(delete("/b")).await.unwrap();
        let keys = index_list(&lc, "my-idx", "0", "99999").await;
        assert_eq!(keys, ["/a", "/c", "/d", "/e"]);

        lc.write(delete_range("/a", "/d")).await.unwrap();
        assert_eq!(index_list(&lc, "my-idx", "0", "99999").await, ["/d", "/e"]);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_secondary_indices_range_scan() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.write(indexed_puts()).await.unwrap();

        let results = index_range_scan(&lc, "my-idx", "1", "3").await;
        let records: Vec<_> = results
            .iter()
            .map(|r| {
                (
                    r.key.clone(),
                    r.value.clone(),
                    r.secondary_index_key.clone(),
                )
            })
            .collect();
        let record = |key: &str, value: &str| {
            let value = Some(value.as_bytes().to_vec());
            (Some(key.as_bytes().to_vec()), value.clone(), value)
        };
        assert_eq!(records, [record("/b", "1"), record("/c", "2")]);
        assert!(
            index_range_scan(&lc, "wrong-idx", "/a", "/d")
                .await
                .is_empty()
        );

        lc.write(delete("/b")).await.unwrap();
        let keys = scanned_keys(index_range_scan(&lc, "my-idx", "0", "99999").await);
        assert_eq!(keys, ["/a", "/c", "/d", "/e"]);

        lc.write(delete_range("/a", "/d")).await.unwrap();
        let keys = scanned_keys(index_range_scan(&lc, "my-idx", "0", "99999").await);
        assert_eq!(keys, ["/d", "/e"]);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_secondary_indices_get() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.write(indexed_puts()).await.unwrap();
        let get = GetRequest {
            key: b"2".to_vec(),
            include_value: true,
            secondary_index_name: Some(b"my-idx".to_vec()),
            ..GetRequest::default()
        };
        let results = read_all(&lc, vec![get]).await.unwrap();
        assert_eq!(results[0].key.as_deref(), Some(&b"/c"[..]));
        assert_eq!(results[0].value.as_deref(), Some(&b"2"[..]));
        lc.close().await.unwrap();
    });
}

/// A range scan through an index that leaves the values out returns the
/// records with their versions and their secondary keys.
#[test]
fn test_secondary_index_range_scan_without_values() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let write = puts(vec![
            PutRequest {
                secondary_indexes: vec![index("my-idx", "1")],
                ..put("/a", "0")
            },
            PutRequest {
                secondary_indexes: vec![index("my-idx", "0")],
                ..put("/b", "1")
            },
        ]);
        lc.write(write).await.unwrap();

        let request = RangeScanRequestView {
            start_inclusive: b"0",
            end_exclusive: b"2",
            secondary_index_name: Some(b"my-idx"),
            include_values: Some(false),
            ..RangeScanRequestView::default()
        };
        let records = range_scan_with(&lc, &request).await;
        let expected = [
            scanned_record("/b", "0", None),
            scanned_record("/a", "1", None),
        ];
        assert_eq!(scanned(&records), expected);
        assert!(records.iter().all(|record| record.version.is_set()));
        lc.close().await.unwrap();
    });
}

/// A range scan through an index reads the records as they were when it
/// started, like the entries of the index: a record deleted since, or moved
/// to another secondary key, comes as it was, with its entry.
#[test]
fn test_secondary_index_range_scan_returns_records_as_of_start() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.write(indexed_puts()).await.unwrap();

        let request = RangeScanRequestView {
            start_inclusive: b"0",
            end_exclusive: b"9",
            secondary_index_name: Some(b"my-idx"),
            ..RangeScanRequestView::default()
        };
        let mut keys = Vec::new();
        lc.range_scan(&request, async |record: &GetResponse| {
            if keys.is_empty() {
                // Once the scan started
                let write = WriteRequest {
                    puts: vec![PutRequest {
                        secondary_indexes: vec![index("my-idx", "8")],
                        ..put("/c", "8")
                    }],
                    deletes: ["/b", "/e"]
                        .map(|key| DeleteRequest {
                            key: key.into(),
                            ..DeleteRequest::default()
                        })
                        .into(),
                    ..WriteRequest::default()
                };
                lc.write(write).await.unwrap();
            }
            let key = String::from_utf8(record.key.clone().unwrap()).unwrap();
            assert_eq!(record.status, Status::OK, "{key}");
            assert_eq!(record.secondary_index_key, record.value, "{key}");
            keys.push(key);
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(keys, ["/a", "/b", "/c", "/d", "/e"]);
        lc.close().await.unwrap();
    });
}

/// Without FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP, the end of a session
/// deletes its ephemeral records but leaves the entries of their indexes, and
/// no write deletes them later: a list returns their keys, and a range scan
/// skips them.
#[test]
fn test_secondary_index_range_scan_skips_leaked_entries() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let session_id = create_session(&lc, 5000).await.unwrap();
        let write = puts(vec![
            PutRequest {
                session_id: Some(session_id),
                secondary_indexes: vec![index("my-idx", "0")],
                ..put("/ephemeral", "0")
            },
            PutRequest {
                secondary_indexes: vec![index("my-idx", "1")],
                ..put("/persistent", "1")
            },
        ]);
        lc.write(write).await.unwrap();
        close_session(&lc, session_id).await.unwrap();

        // The index still lists the record of the ended session
        let keys = index_list(&lc, "my-idx", "0", "9").await;
        assert_eq!(keys, ["/ephemeral", "/persistent"]);
        let records = index_range_scan(&lc, "my-idx", "0", "9").await;
        let expected = [scanned_record("/persistent", "1", Some("1"))];
        assert_eq!(scanned(&records), expected);
        assert_eq!(records[0].status, Status::OK);
        lc.close().await.unwrap();
    });
}

/// A list through an index returns a record once for each of its entries in
/// the range, in the order of their secondary keys.
#[test]
fn test_secondary_indices_multiple_keys_for_same_idx() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let records = ["a", "b", "c", "d", "e"].map(|key| PutRequest {
            secondary_indexes: vec![index("idx", key), index("idx", &key.to_uppercase())],
            ..put(format!("/{key}"), "0")
        });
        lc.write(puts(records.into())).await.unwrap();

        assert_eq!(index_list(&lc, "idx", "b", "d").await, ["/b", "/c"]);
        // Using alternate values on the same index
        assert_eq!(index_list(&lc, "idx", "B", "D").await, ["/b", "/c"]);
        // Repeated primary keys when multiple indexes
        let expected = ["/a", "/b", "/c", "/d", "/e", "/a", "/b", "/c", "/d", "/e"];
        assert_eq!(index_list(&lc, "idx", "A", "z").await, expected);

        lc.write(delete("/b")).await.unwrap();
        let keys = index_list(&lc, "idx", "a", "z").await;
        assert_eq!(keys, ["/a", "/c", "/d", "/e"]);
        lc.close().await.unwrap();
    });
}

/// A get through an index finds the entries of that index only, around the
/// edges of its entries, next to which the entries of the other indexes sort.
#[test]
fn test_secondary_indices_get_bounded_to_requested_index() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        // Three indexes whose entries are next to each other among the keys:
        // "id" < "md5" < "schemaId". The "md5" index only has "m"
        let records = [
            ("/id-aa", "0", "id", "aa"),
            ("/md5-m", "1", "md5", "m"),
            ("/schema-zz", "2", "schemaId", "zz"),
        ];
        let write = records.map(|(key, value, name, secondary_key)| PutRequest {
            secondary_indexes: vec![index(name, secondary_key)],
            ..put(key, value)
        });
        lc.write(puts(write.into())).await.unwrap();

        let md5 = || found("/md5-m", "m");
        let cases = [
            // The entry of "md5", from around it
            ("md5", KeyComparisonType::EQUAL, "m", md5()),
            ("md5", KeyComparisonType::CEILING, "b", md5()),
            ("md5", KeyComparisonType::HIGHER, "b", md5()),
            ("md5", KeyComparisonType::FLOOR, "x", md5()),
            ("md5", KeyComparisonType::LOWER, "x", md5()),
            // Below it, not the entries of "id"
            ("md5", KeyComparisonType::FLOOR, "b", None),
            ("md5", KeyComparisonType::LOWER, "b", None),
            ("md5", KeyComparisonType::EQUAL, "aa", None),
            // Above it, not the entries of "schemaId"
            ("md5", KeyComparisonType::CEILING, "x", None),
            ("md5", KeyComparisonType::HIGHER, "x", None),
            ("md5", KeyComparisonType::HIGHER, "m", None),
            ("md5", KeyComparisonType::EQUAL, "zz", None),
            // An index without entries
            ("missing", KeyComparisonType::FLOOR, "x", None),
            ("missing", KeyComparisonType::CEILING, "b", None),
            ("missing", KeyComparisonType::LOWER, "x", None),
            ("missing", KeyComparisonType::HIGHER, "b", None),
        ];
        for (name, comparison, key, expected) in cases {
            let response = read_one(&lc, get_request(name, key, comparison)).await;
            assert_eq!(got(&response), expected, "{name} {comparison:?} {key}");
        }
        lc.close().await.unwrap();
    });
}

/// Every record is indexed by its own key, so a get through the index finds
/// the same record as the same get of the keys, in either key sorting. The
/// keys mix '/' with the bytes right below and above it, and "/" right after
/// the '/' that ends the prefix of the index makes a "//". The hierarchical
/// sorting groups the entries of an index by level, and other internal keys
/// sort between the groups: here, the entries of a second index, and the
/// shadow key of the ephemeral record.
#[test]
fn test_secondary_indices_get_follows_key_sorting() {
    let keys = ["a.c", "a0", "b/x", "a/y/z", "/"];
    let ephemeral = "a0";
    let queries = [
        "/", "a", "a.c", "a/", "a/y/y", "a/y/z", "a/z", "a0", "b", "b/x", "b/y", "c/d/e/f",
    ];
    let comparisons = [
        KeyComparisonType::FLOOR,
        KeyComparisonType::LOWER,
        KeyComparisonType::CEILING,
        KeyComparisonType::HIGHER,
    ];
    for key_sorting in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async |env| {
            let lc = env.leader_with(key_sorting, &[]).await;
            let session_id = create_session(&lc, 60_000).await.unwrap();
            let records = keys.map(|key| PutRequest {
                session_id: (key == ephemeral).then_some(session_id),
                secondary_indexes: vec![index("idx", key), index("other", key)],
                ..put(key, key)
            });
            lc.write(puts(records.into())).await.unwrap();

            for key in keys {
                let get = get_request("idx", key, KeyComparisonType::EQUAL);
                let response = read_one(&lc, get).await;
                assert_eq!(got(&response), found(key, key), "{key_sorting:?} {key:?}");
            }
            for comparison in comparisons {
                for query in queries {
                    let context = format!("{key_sorting:?} {comparison:?} {query:?}");
                    let of_keys = GetRequest {
                        secondary_index_name: None,
                        ..get_request("", query, comparison)
                    };
                    let gets = vec![of_keys, get_request("idx", query, comparison)];
                    let responses = read_all(&lc, gets).await.unwrap();
                    let [of_keys, through_index]: [GetResponse; 2] = responses.try_into().unwrap();
                    assert_eq!(of_keys.status, through_index.status, "{context}");
                    assert_eq!(of_keys.key, through_index.key, "{context}");
                    let secondary_key = &through_index.secondary_index_key;
                    assert_eq!(&of_keys.key, secondary_key, "{context}");
                }
            }
            lc.close().await.unwrap();
        });
    }
}

/// A get through an index skips the entries of the secondary keys that extend
/// the requested one with the separator, which sort among the entries of the
/// key, in either key sorting: the entries of "a\x01" sort before the one of
/// "a", and the ones of "a\x01x" after it.
#[test]
fn test_secondary_index_get_skips_entries_of_longer_secondary_keys() {
    for key_sorting in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async |env| {
            let lc = env.leader_with(key_sorting, &[]).await;
            let records = [
                ("/a", "a"),
                ("/b", "a\x01"),
                ("/c", "a\x01x"),
                ("/d", "b\x01"),
            ];
            let write = records.map(|(key, secondary_key)| PutRequest {
                secondary_indexes: vec![index("my-idx", secondary_key)],
                ..put(key, key)
            });
            lc.write(puts(write.into())).await.unwrap();

            let cases = [
                (KeyComparisonType::EQUAL, "a", Some("/a")),
                (KeyComparisonType::FLOOR, "a", Some("/a")),
                (KeyComparisonType::CEILING, "a", Some("/a")),
                (KeyComparisonType::EQUAL, "a\x01", Some("/b")),
                (KeyComparisonType::EQUAL, "a\x01x", Some("/c")),
                // Without entries of the key, the get goes on from the
                // requested key
                (KeyComparisonType::CEILING, "b", Some("/d")),
                (KeyComparisonType::EQUAL, "b", None),
                (KeyComparisonType::EQUAL, "0", None),
            ];
            for (comparison, key, expected) in cases {
                let response = read_one(&lc, get_request("my-idx", key, comparison)).await;
                let found_key = got(&response).map(|(key, _)| key);
                let context = format!("{key_sorting:?} {comparison:?} {key:?}");
                assert_eq!(found_key.as_deref(), expected, "{context}");
            }
            lc.close().await.unwrap();
        });
    }
}

/// Every record is indexed by its own key, so a list or a range scan through
/// the index returns the same records as on the keys, in either key sorting.
/// The hierarchical sorting groups the entries of an index by level, and
/// other internal keys sort between the groups: here, the entries of a second
/// index, and the shadow key of the ephemeral record. Most ranges go from a
/// level to another, and some start or end on "/", or end on a key ending in
/// "//", like the ranges of the children of a key.
#[test]
fn test_secondary_indices_list_follows_key_sorting() {
    let keys = [
        "a", "b", "a/b", "b/c", "/", "/a", "/b", "/a/b", "a/b/c", "/a/b/c",
    ];
    let ephemeral = "b";
    let ranges = [
        ("a", "b/d"),
        ("", "/a/b"),
        ("/c", "a/b/d"),
        ("c", "/"),
        ("/", "//"),
        ("/a/", "/a//"),
        ("a/", "c"),
        ("", "z"),
        ("b", "a"),
    ];
    for key_sorting in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async |env| {
            let lc = env.leader_with(key_sorting, &[]).await;
            let session_id = create_session(&lc, 60_000).await.unwrap();
            let records = keys.map(|key| PutRequest {
                session_id: (key == ephemeral).then_some(session_id),
                secondary_indexes: vec![index("idx", key), index("other", key)],
                ..put(key, key)
            });
            lc.write(puts(records.into())).await.unwrap();

            let list = async |start: &str, end: &str, index: Option<&str>| {
                let request = ListRequestView {
                    start_inclusive: start.as_bytes(),
                    end_exclusive: end.as_bytes(),
                    secondary_index_name: index.map(str::as_bytes),
                    ..ListRequestView::default()
                };
                list_with(&lc, &request).await
            };
            let scan = async |start: &str, end: &str, index: Option<&str>| {
                let request = RangeScanRequestView {
                    start_inclusive: start.as_bytes(),
                    end_exclusive: end.as_bytes(),
                    secondary_index_name: index.map(str::as_bytes),
                    ..RangeScanRequestView::default()
                };
                let records = range_scan_with(&lc, &request).await;
                // Each record has its key as value
                assert!(records.iter().all(|record| record.key == record.value));
                scanned_keys(records)
            };

            for (start, end) in ranges {
                let context = format!("{key_sorting:?} [{start:?}, {end:?})");
                let of_keys = list(start, end, None).await;
                let through_index = list(start, end, Some("idx")).await;
                assert_eq!(through_index, of_keys, "List {context}");
                let of_keys = scan(start, end, None).await;
                let through_index = scan(start, end, Some("idx")).await;
                assert_eq!(through_index, of_keys, "RangeScan {context}");
            }

            // A range through an index ends before its first entry when the
            // end key is empty, while on the keys an empty end key means no
            // upper bound
            for start in ["", "a", "/"] {
                assert!(list(start, "", Some("idx")).await.is_empty(), "{start:?}");
                assert!(scan(start, "", Some("idx")).await.is_empty(), "{start:?}");
            }
            lc.close().await.unwrap();
        });
    }
}

/// A range through an index with an inclusive end returns the records of the
/// range without its end, followed by the records whose secondary key is the
/// end, unless the start is after the end. The secondary keys aren't unique,
/// and many extend others: with a byte below '~', like "k-12" for "k-1", with
/// the separator of the entries of the indexes, or with a byte below it. None
/// of them may come with the records of the end, in either key sorting, nor
/// may the entries of another index or the shadow key of an ephemeral record,
/// which the hierarchical sorting puts between the levels of the entries. On
/// the keys, a range with an inclusive end returns the record of the end too.
#[test]
fn test_secondary_index_list_and_range_scan_end_inclusive() {
    let secondary_keys = [
        "k-1", "k-12", "k-1:a", "k-1_b", "k-1~", "k-1\x00", "k-1\x01", "k-1\x01x", "k-0", "k-2",
        "", "/", "//", "a/b", "a/b/c", "a//", "/a", "/a//", "z",
    ];
    let bounds: Vec<&str> = secondary_keys
        .into_iter()
        .chain(["k", "k-1~~", "a/", "~"])
        .collect();
    // Two records for each secondary key. An entry of an index has the
    // escaped key of its record, so the record with a '/' in its key comes
    // first
    let records: Vec<(String, &str)> = (secondary_keys.iter().enumerate())
        .flat_map(|(i, &secondary_key)| {
            [format!("p-{i:02}"), format!("p/{i:02}")].map(|key| (key, secondary_key))
        })
        .collect();
    let ephemeral = &records[0].0;
    // Records without an index, with keys that end in "//" or extend others
    let unindexed = ["q/", "q//", "q-1", "q-1\x00"];
    let primary_bounds: Vec<&str> = unindexed
        .into_iter()
        .chain(["p-00", "p-05", "p/00", "p/05~", "p", "q", "r"])
        .collect();

    for key_sorting in [Encoder::Natural, Encoder::Hierarchical] {
        let compare_keys = |a: &str, b: &str| {
            let (mut a_buf, mut b_buf) = (Vec::new(), Vec::new());
            let a = key_sorting.encode(a.as_bytes(), &mut a_buf);
            a.cmp(key_sorting.encode(b.as_bytes(), &mut b_buf))
        };
        simulate(async |env| {
            let lc = env.leader_with(key_sorting, &[]).await;
            let session_id = create_session(&lc, 60_000).await.unwrap();
            let indexed = records.iter().map(|(key, secondary_key)| PutRequest {
                session_id: (key == ephemeral).then_some(session_id),
                secondary_indexes: vec![index("idx", secondary_key), index("other", secondary_key)],
                ..put(key, key)
            });
            let all = indexed.chain(unindexed.map(|key| put(key, key))).collect();
            lc.write(puts(all)).await.unwrap();

            let list = async |index: Option<&str>, start: &str, end: &str, end_inclusive| {
                let request = ListRequestView {
                    start_inclusive: start.as_bytes(),
                    end_exclusive: end.as_bytes(),
                    secondary_index_name: index.map(str::as_bytes),
                    end_inclusive,
                    ..ListRequestView::default()
                };
                list_with(&lc, &request).await
            };
            let scan = async |index: Option<&str>, start: &str, end: &str, end_inclusive| {
                let request = RangeScanRequestView {
                    start_inclusive: start.as_bytes(),
                    end_exclusive: end.as_bytes(),
                    secondary_index_name: index.map(str::as_bytes),
                    end_inclusive,
                    ..RangeScanRequestView::default()
                };
                scanned(&range_scan_with(&lc, &request).await)
            };

            // The records in the order of their entries in the index: for the
            // keys that no other key extends with a byte up to the separator,
            // and that don't end in "//", which the hierarchical sorting puts
            // one level after the key, it's the order of the secondary keys
            let escaped = |key: &str| {
                let mut escaped = Vec::new();
                path_escape(key.as_bytes(), &mut escaped);
                escaped
            };
            let mut ordered = records.clone();
            ordered.sort_by(|(a, a_secondary_key), (b, b_secondary_key)| {
                let by_secondary_key = compare_keys(a_secondary_key, b_secondary_key);
                by_secondary_key.then_with(|| escaped(a).cmp(&escaped(b)))
            });
            let plain = |key: &str| !key.contains(['\x00', '\x01']) && !key.ends_with("//");

            let idx = Some("idx");
            // The point lookup of the motivation: none of the keys that extend
            // "k-1" comes with it
            assert_eq!(list(idx, "k-1", "k-1", true).await, ["p/00", "p-00"]);
            assert!(list(idx, "k-1", "k-1", false).await.is_empty());

            for &start in &bounds {
                for &end in &bounds {
                    let context = format!("{key_sorting:?} [{start:?}, {end:?}]");
                    let mut expected = list(idx, start, end, false).await;
                    let mut expected_scan = scan(idx, start, end, false).await;
                    if compare_keys(start, end).is_le() {
                        for (key, secondary_key) in &ordered {
                            if *secondary_key == end {
                                expected.push(key.clone());
                                expected_scan.push(scanned_record(key, end, Some(key)));
                            }
                        }
                    }
                    let listed = list(idx, start, end, true).await;
                    assert_eq!(listed, expected, "List {context}");
                    let scanned = scan(idx, start, end, true).await;
                    assert_eq!(scanned, expected_scan, "RangeScan {context}");

                    if !plain(start) || !plain(end) {
                        continue;
                    }
                    // Through the plain keys, the range is the one of the key
                    // sorting
                    let in_range: Vec<&String> = (ordered.iter())
                        .filter(|(_, secondary_key)| {
                            plain(secondary_key)
                                && compare_keys(start, secondary_key).is_le()
                                && compare_keys(secondary_key, end).is_le()
                        })
                        .map(|(key, _)| key)
                        .collect();
                    let secondary_key_of =
                        |key: &String| records.iter().find(|(k, _)| k == key).unwrap().1;
                    let listed_plain: Vec<&String> = (listed.iter())
                        .filter(|key| plain(secondary_key_of(key)))
                        .collect();
                    assert_eq!(listed_plain, in_range, "List {context} of the plain keys");
                }
            }

            // On the keys, the end is a key like any other
            let stored = |key: &str| {
                unindexed.contains(&key) || records.iter().any(|(stored, _)| stored == key)
            };
            for &start in &primary_bounds {
                for &end in &primary_bounds {
                    let context = format!("{key_sorting:?} [{start:?}, {end:?}]");
                    let mut expected = list(None, start, end, false).await;
                    let mut expected_scan = scan(None, start, end, false).await;
                    if compare_keys(start, end).is_le() && stored(end) {
                        expected.push(end.to_owned());
                        expected_scan.push(scanned_record(end, "", Some(end)));
                    }
                    let listed = list(None, start, end, true).await;
                    assert_eq!(listed, expected, "List {context}");
                    let scanned = scan(None, start, end, true).await;
                    assert_eq!(scanned, expected_scan, "RangeScan {context}");
                }
            }
            // With an inclusive end, an empty end is the empty key, not an
            // open end
            assert!(list(None, "", "", true).await.is_empty());
            assert!(scan(None, "", "", true).await.is_empty());
            lc.close().await.unwrap();
        });
    }
}

/// The secondary key is stored as the client gave it, so it can be empty or
/// hold the separator of the key of the record: neither changes which record
/// an entry points to, and a get through the index finds the records by those
/// secondary keys.
#[test]
fn test_secondary_indices_secondary_key_with_separator() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let mut sneaky = b"k1\x01".to_vec();
        path_escape(b"/not-a-real-key", &mut sneaky);
        let sneaky = String::from_utf8(sneaky).unwrap();
        let write = puts(vec![
            PutRequest {
                secondary_indexes: vec![index("my-idx", &sneaky)],
                ..put("/a", "0")
            },
            PutRequest {
                secondary_indexes: vec![index("my-idx", "")],
                ..put("/b", "1")
            },
        ]);
        lc.write(write).await.unwrap();

        let list = ListRequestView {
            end_exclusive: b"\xff",
            secondary_index_name: Some(b"my-idx"),
            ..ListRequestView::default()
        };
        assert_eq!(list_with(&lc, &list).await, ["/b", "/a"]);
        // With their secondary keys, the empty one included
        let scan = RangeScanRequestView {
            end_exclusive: b"\xff",
            secondary_index_name: Some(b"my-idx"),
            ..RangeScanRequestView::default()
        };
        let records = range_scan_with(&lc, &scan).await;
        let expected = [
            scanned_record("/b", "", Some("1")),
            scanned_record("/a", &sneaky, Some("0")),
        ];
        assert_eq!(scanned(&records), expected);
        assert_eq!(records[0].secondary_index_key.as_deref(), Some(&b""[..]));
        for (secondary_key, key) in [(sneaky.as_str(), "/a"), ("", "/b")] {
            let get = get_request("my-idx", secondary_key, KeyComparisonType::EQUAL);
            let response = read_one(&lc, get).await;
            let expected = found(key, secondary_key);
            assert_eq!(got(&response), expected, "{secondary_key:?}");
        }
        lc.close().await.unwrap();
    });
}

/// The end of a session deletes the entries of the indexes of its ephemeral
/// records with FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP. Without it, the
/// end is applied as by the servers that don't support the feature, which
/// leave the entries: otherwise the replicas of a mixed ensemble would
/// diverge.
#[test]
fn test_secondary_indices_session_end() {
    let cases: [(&[Feature], &[&str], &[&str]); 2] = [
        (
            &[Feature::FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP],
            &["/persistent"],
            &[],
        ),
        (&[], &["/ephemeral", "/persistent"], &["/ephemeral"]),
    ];
    for (features, expected_my_idx, expected_other_idx) in cases {
        simulate(async |env| {
            let lc = env.leader_with(Encoder::Hierarchical, features).await;
            let session_id = create_session(&lc, 5000).await.unwrap();
            let write = puts(vec![
                PutRequest {
                    session_id: Some(session_id),
                    secondary_indexes: vec![index("my-idx", "0"), index("other-idx", "0")],
                    ..put("/ephemeral", "0")
                },
                PutRequest {
                    secondary_indexes: vec![index("my-idx", "1")],
                    ..put("/persistent", "1")
                },
            ]);
            lc.write(write).await.unwrap();
            close_session(&lc, session_id).await.unwrap();
            assert_eq!(lc.value_of(b"/ephemeral").await, None);

            let list_index = async |name: &str| {
                let request = ListRequestView {
                    end_exclusive: b"\xff",
                    secondary_index_name: Some(name.as_bytes()),
                    ..ListRequestView::default()
                };
                list_with(&lc, &request).await
            };
            let listed = list_index("my-idx").await;
            assert_eq!(listed, expected_my_idx, "{features:?}");
            let listed = list_index("other-idx").await;
            assert_eq!(listed, expected_other_idx, "{features:?}");
            lc.close().await.unwrap();
        });
    }
}

/// A get through an index with HIGHER steps past the entries of the requested
/// key, which many records share, in either key sorting.
#[test]
fn test_secondary_indices_get_higher_skips_shared_secondary_key() {
    for key_sorting in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async |env| {
            let lc = env.leader_with(key_sorting, &[]).await;
            // Many records share the secondary key "m", with one record on
            // each side of it
            let shared = (0..50).map(|i| (format!("m-{i:02}"), "m"));
            let records = [("l".to_owned(), "l"), ("n".to_owned(), "n")];
            let write = records
                .into_iter()
                .chain(shared)
                .map(|(key, secondary_key)| PutRequest {
                    secondary_indexes: vec![index("idx", secondary_key)],
                    ..put(&key, &key)
                });
            lc.write(puts(write.collect())).await.unwrap();

            let cases = [
                ("l", found("m-00", "m")),
                ("m", found("n", "n")),
                ("n", None),
            ];
            for (key, expected) in cases {
                let get = get_request("idx", key, KeyComparisonType::HIGHER);
                let response = read_one(&lc, get).await;
                let context = format!("{key_sorting:?} higher than {key:?}");
                assert_eq!(got(&response), expected, "{context}");
            }
            lc.close().await.unwrap();
        });
    }
}

/// A get through an index with HIGHER finds the key that extends the
/// requested one with the separator, whose entry sorts among the entries of
/// the requested key, in either key sorting: it can't seek past the end of
/// those.
#[test]
fn test_secondary_index_get_higher_returns_longer_key_with_separator() {
    for key_sorting in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async |env| {
            let lc = env.leader_with(key_sorting, &[]).await;
            let records = [("/a", "a"), ("/c", "a\x01x"), ("/d", "b")];
            let write = records.map(|(key, secondary_key)| PutRequest {
                secondary_indexes: vec![index("idx", secondary_key)],
                ..put(key, key)
            });
            lc.write(puts(write.into())).await.unwrap();

            let get = get_request("idx", "a", KeyComparisonType::HIGHER);
            let response = read_one(&lc, get).await;
            assert_eq!(got(&response), found("/c", "a\x01x"), "{key_sorting:?}");
            lc.close().await.unwrap();
        });
    }
}

#[test]
fn test_leader_error_status() {
    let status = GrpcStatus::from(LeaderError::InvalidTerm {
        term: 1,
        current: 2,
    });
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::InvalidTerm)
    );
    let status = GrpcStatus::from(LeaderError::UnsupportedFeatures {
        term: 1,
        features: vec![EnumValue::from(999)],
    });
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::UnsupportedFeatures)
    );
    let status = GrpcStatus::from(LeaderError::NotLeader);
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::NodeIsNotLeader)
    );
    let status = GrpcStatus::from(LeaderError::InvalidStatus {
        status: ServingStatus::FENCED,
    });
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::InvalidStatus)
    );
    let status = GrpcStatus::from(LeaderError::Closed);
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::ResourceUnavailable)
    );
    let status = GrpcStatus::from(LeaderError::Session(SessionError::SessionNotFound));
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::SessionNotFound)
    );
    let status = GrpcStatus::from(LeaderError::AllFollowersAttached);
    assert_eq!(status.code(), Code::Unknown);
    let status = GrpcStatus::from(LeaderError::Cancelled);
    assert_eq!(status.code(), Code::Canceled);
}

#[test]
fn test_leader_controller_become_leader_rf2() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader_with(
            &lc,
            &become_leader_request(1, 2, &[("f1", INVALID_TERM, INVALID_OFFSET)]),
        )
        .await
        .unwrap();
        assert_eq!(lc.term(), 1);
        assert_eq!(lc.status(), ServingStatus::LEADER);

        let response = write(&lc, "a").await.unwrap();
        assert_eq!(response.puts.len(), 1);
        assert_eq!(response.puts[0].status, Status::OK);
        assert_eq!(response.puts[0].version.version_id, 0);
        assert_eq!(env.rpc.sent("f1"), vec![0]);
        let results = read_all(&lc, vec![get_value("a")]).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].status, Status::OK);
        assert_eq!(results[0].value.as_deref(), Some(&b"a"[..]));

        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 0));
        assert_eq!(lc.term(), 2);
        assert_eq!(lc.status(), ServingStatus::FENCED);
        assert!(lc.state.borrow().followers.is_empty());
        let err = write(&lc, "a").await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        let err = read_all(&lc, vec![get_value("a")]).await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 5).await.unwrap();
        become_leader_with(
            &lc,
            &become_leader_request(5, 3, &[("f1", INVALID_TERM, INVALID_OFFSET)]),
        )
        .await
        .unwrap();

        add_follower(&lc, 5, "f1", (INVALID_TERM, INVALID_OFFSET), None)
            .await
            .unwrap();
        add_follower(&lc, 5, "f2", (INVALID_TERM, INVALID_OFFSET), None)
            .await
            .unwrap();
        let err = add_follower(&lc, 5, "f3", (INVALID_TERM, INVALID_OFFSET), None)
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::AllFollowersAttached), "{err}");
        assert_eq!(err.to_string(), "all followers are already attached");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower_repeated() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 5).await.unwrap();
        become_leader_with(
            &lc,
            &become_leader_request(5, 3, &[("f1", INVALID_TERM, INVALID_OFFSET)]),
        )
        .await
        .unwrap();

        add_follower(&lc, 5, "f1", (INVALID_TERM, INVALID_OFFSET), None)
            .await
            .unwrap();
        add_follower(&lc, 5, "f1", (INVALID_TERM, INVALID_OFFSET), None)
            .await
            .unwrap();
        assert_eq!(lc.state.borrow().followers.len(), 1);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower_truncate() {
    simulate(async |env| {
        for offset in 0..10 {
            let mut entry = write_entry(offset, puts(vec![put("my-key", "")]));
            entry.term = 5;
            env.append(&entry).await;
        }
        env.update_term(5).await;
        let lc = env.open().await;
        new_term(&lc, 6).await.unwrap();
        become_leader_with(&lc, &become_leader_request(6, 3, &[("f1", 5, 9)]))
            .await
            .unwrap();
        for _ in 10..20 {
            let response = write(&lc, "my-key").await.unwrap();
            assert_eq!(response.puts[0].status, Status::OK);
        }

        truncate_to(&env.rpc, 5, 9);
        add_follower(&lc, 6, "f2", (5, 12), None).await.unwrap();
        let truncates = env.rpc.truncates.borrow().clone();
        assert_eq!(truncates.len(), 1);
        let (follower, request) = &truncates[0];
        assert_eq!(follower, "f2");
        assert_eq!(request.namespace, NAMESPACE.as_bytes());
        assert_eq!(request.term, 6);
        assert_eq!(request.shard, SHARD);
        assert_eq!(
            (request.head_entry_id.term, request.head_entry_id.offset),
            (5, 9)
        );
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower_check_term() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 5).await.unwrap();
        become_leader_with(
            &lc,
            &become_leader_request(5, 3, &[("f1", INVALID_TERM, INVALID_OFFSET)]),
        )
        .await
        .unwrap();
        for term in [4, 6] {
            let err = add_follower(&lc, term, "f2", (INVALID_TERM, INVALID_OFFSET), None)
                .await
                .unwrap_err();
            assert!(matches!(err, LeaderError::InvalidTerm { .. }), "{err}");
        }
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower_rejects_unsupported_features() {
    simulate(async |env| {
        let lc = env.open().await;
        let checksum = [Feature::FEATURE_DB_CHECKSUM];
        new_term_with_features(&lc, 5, &checksum).await;
        let mut request = become_leader_request(5, 4, &[("f1", INVALID_TERM, INVALID_OFFSET)]);
        request.features_supported = vec![Feature::FEATURE_DB_CHECKSUM.into()];
        become_leader_with(&lc, &request).await.unwrap();

        let invalid = (INVALID_TERM, INVALID_OFFSET);
        let err = add_follower_with_features(&lc, "f2", invalid, Some(&[]))
            .await
            .unwrap_err();
        assert!(
            matches!(err, LeaderError::FollowerMissingFeatures { .. }),
            "{err}"
        );
        assert_eq!(
            ProtocolError::from_status(&GrpcStatus::from(err)),
            Some(ProtocolError::UnsupportedFeatures)
        );
        add_follower_with_features(&lc, "f2", invalid, None)
            .await
            .unwrap();
        add_follower_with_features(&lc, "f3", invalid, Some(&checksum))
            .await
            .unwrap();
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_with_follower_seeded_from_snapshot() {
    // The first entry of the leader's log, or -1 for none, the follower's
    // offset, and the first entry it gets, or -1 for a snapshot
    for (wal_first_offset, follower_offset, first_append) in [
        (0, 5, 6),
        (6, 5, 6),
        (8, 5, INVALID_OFFSET),
        (INVALID_OFFSET, 9, 10),
        (INVALID_OFFSET, 5, INVALID_OFFSET),
    ] {
        simulate(async |env| {
            env.seed(wal_first_offset, 10, 1).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();
            become_leader_with(
                &lc,
                &become_leader_request(2, 3, &[("f1", INVALID_TERM, follower_offset)]),
            )
            .await
            .unwrap();
            let _ = env
                .runtime
                .timeout(Duration::from_millis(100), write(&lc, "other-key"))
                .await;

            assert!(
                env.rpc.truncates.borrow().is_empty(),
                "the empty wal of the follower got truncated"
            );
            env.check_first_append("f1", first_append).await;
            lc.close().await.unwrap();
        });
    }
}

#[test]
fn test_leader_controller_become_leader_with_empty_wal_and_follower_with_entries() {
    for follower_offset in [9, 5, 12] {
        simulate(async |env| {
            env.seed(INVALID_OFFSET, 0, 0).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();
            let result = become_leader_with(
                &lc,
                &become_leader_request(2, 3, &[("f1", 0, follower_offset)]),
            )
            .await;
            if follower_offset == 12 {
                let err = result.unwrap_err();
                assert!(matches!(err, LeaderError::InvalidTerm { .. }), "{err}");
            } else {
                result.unwrap();
                assert!(
                    env.rpc.truncates.borrow().is_empty(),
                    "the follower got truncated"
                );
                env.check_first_append("f1", INVALID_OFFSET).await;
            }
            lc.close().await.unwrap();
        });
    }
}

#[test]
fn test_leader_controller_become_leader_with_follower_behind_the_wal_of_the_leader() {
    struct Case {
        wal_first_offset: i64,
        wal_term_two_offset: i64,
        follower_offset: i64,
        follower_commit_offset: Option<i64>,
        late: bool,
        truncate_offset: Option<i64>,
        first_append: i64,
    }
    let case = |wal_first_offset,
                follower_offset,
                follower_commit_offset,
                late,
                truncate_offset,
                first_append| Case {
        wal_first_offset,
        wal_term_two_offset: 0,
        follower_offset,
        follower_commit_offset,
        late,
        truncate_offset,
        first_append,
    };
    let cases = [
        case(6, 5, Some(5), false, None, 6),
        case(6, 5, Some(5), true, None, 6),
        case(6, 5, Some(7), false, None, 6),
        case(6, 7, Some(5), false, Some(5), 6),
        case(6, 7, Some(5), true, Some(5), 6),
        Case {
            wal_term_two_offset: 6,
            ..case(0, 7, Some(3), false, Some(5), 6)
        },
        case(8, 5, Some(5), false, None, INVALID_OFFSET),
        case(0, 5, None, false, Some(INVALID_OFFSET), 0),
        case(6, 5, None, false, None, INVALID_OFFSET),
    ];
    for test in cases {
        simulate(async |env| {
            let lc = env
                .leader_with_wal_after(test.wal_first_offset, test.wal_term_two_offset)
                .await;
            truncate_to(&env.rpc, 3, test.truncate_offset.unwrap_or(INVALID_OFFSET));
            let mut request = become_leader_request(3, 3, &[]);
            if !test.late {
                request = become_leader_request(3, 3, &[("f1", 1, test.follower_offset)]);
                if let Some(commit_offset) = test.follower_commit_offset {
                    request
                        .follower_commit_offsets
                        .insert("f1".to_owned(), commit_offset);
                }
            }
            become_leader_with(&lc, &request).await.unwrap();
            if test.late {
                add_follower(
                    &lc,
                    3,
                    "f1",
                    (1, test.follower_offset),
                    test.follower_commit_offset,
                )
                .await
                .unwrap();
            }

            let truncates = env.rpc.truncates.borrow().clone();
            match test.truncate_offset {
                Some(offset) => {
                    assert_eq!(truncates.len(), 1);
                    assert_eq!(truncates[0].1.head_entry_id.offset, offset);
                }
                None => assert!(truncates.is_empty(), "the follower got truncated"),
            }
            env.check_first_append("f1", test.first_append).await;
            lc.close().await.unwrap();
        });
    }
}

#[test]
fn test_leader_controller_refuses_a_follower_with_committed_entries_it_doesnt_have() {
    for late in [false, true] {
        simulate(async |env| {
            let lc = env.leader_with_wal_after(0, 0).await;
            let err = if late {
                become_leader_with(&lc, &become_leader_request(3, 3, &[]))
                    .await
                    .unwrap();
                add_follower(&lc, 3, "f1", (2, 12), Some(12))
                    .await
                    .unwrap_err()
            } else {
                let mut request = become_leader_request(3, 3, &[("f1", 2, 12)]);
                request.follower_commit_offsets.insert("f1".to_owned(), 12);
                let err = become_leader_with(&lc, &request).await.unwrap_err();
                assert_eq!(lc.status(), ServingStatus::FENCED);
                err
            };
            assert!(matches!(err, LeaderError::FollowerAhead { .. }), "{err}");
            assert_eq!(
                err.to_string(),
                "the follower has committed entries the leader doesn't have. follower-commit-offset: 12 - \
                 leader-head-offset: 9: oxia: resource conflict"
            );
            assert_eq!(
                ProtocolError::from_status(&GrpcStatus::from(err)),
                Some(ProtocolError::ResourceConflict)
            );
            assert!(
                env.rpc.truncates.borrow().is_empty(),
                "the follower got truncated"
            );
            lc.close().await.unwrap();
        });
    }
}

#[test]
fn test_leader_controller_become_leader_rejects_a_follower_of_a_higher_term() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let err = become_leader_with(&lc, &become_leader_request(1, 2, &[("f1", 0, 0)]))
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::InvalidTerm { .. }), "{err}");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_commits_earlier_terms_with_an_entry_of_its_term_with_followers()
 {
    simulate(async |env| {
        env.append_writes(0..1).await;
        env.rpc.manual_acks.set(true);
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();

        let mut leading = env.runtime.spawn({
            let lc = Rc::clone(&lc);
            async move {
                become_leader_with(
                    &lc,
                    &become_leader_request(2, 3, &[("f1", INVALID_TERM, INVALID_OFFSET)]),
                )
                .await
            }
        });
        env.eventually(|| !env.rpc.entries("f1").is_empty()).await;
        assert_eq!(env.rpc.entries("f1")[0].term, 1);
        env.rpc.ack("f1", 0);

        env.eventually(|| env.rpc.entries("f1").len() == 2).await;
        let entry = env.rpc.entries("f1")[1].clone();
        assert_eq!((entry.term, entry.offset), (2, 1));
        assert_eq!(entry.value, NO_OP_VALUE);
        assert!(
            env.runtime
                .timeout(Duration::from_millis(100), &mut leading)
                .await
                .is_err(),
            "BecomeLeader returned before the entry of its term is committed"
        );

        env.rpc.ack("f1", 1);
        leading.await.unwrap();
        assert_eq!(lc.status(), ServingStatus::LEADER);
        assert_eq!(get(&lc.db().unwrap(), "key-0").await.status, Status::OK);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_rejects_more_followers_than_the_replication_factor() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let invalid = (INVALID_TERM, INVALID_OFFSET);
        let request = become_leader_request(
            1,
            2,
            &[("f1", invalid.0, invalid.1), ("f2", invalid.0, invalid.1)],
        );
        let err = become_leader_with(&lc, &request).await.unwrap_err();
        assert!(
            matches!(
                err,
                LeaderError::Tracker(QuorumAckError::TooManyCursors { .. })
            ),
            "{err}"
        );
        assert_eq!(lc.status(), ServingStatus::FENCED);
        assert!(lc.state.borrow().followers.is_empty());
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower_rejects_when_not_leader() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let err = add_follower(&lc, 1, "f1", (INVALID_TERM, INVALID_OFFSET), None)
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower_of_an_earlier_term_without_truncation() {
    simulate(async |env| {
        let lc = env.leader_with_term_history().await;
        add_follower(&lc, 3, "f1", (1, 1), None).await.unwrap();
        env.check_first_append("f1", 2).await;
        assert!(env.rpc.truncates.borrow().is_empty());
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_follower_fails_when_the_truncation_fails() {
    for observer in [false, true] {
        simulate(async |env| {
            let lc = env.leader_with_term_history().await;
            *env.rpc.truncate.borrow_mut() =
                Box::new(|_, _| Err(GrpcStatus::new(Code::Unknown, "injected")));
            let err = if observer {
                add_observer(&lc, 3, "f1", (0, 0), None).await
            } else {
                add_follower(&lc, 3, "f1", (0, 0), None).await
            }
            .unwrap_err();
            assert!(
                matches!(&err, LeaderError::Rpc(status) if status.message() == "injected"),
                "{err}"
            );
            assert_eq!(GrpcStatus::from(err).message(), "injected");
            let truncates = env.rpc.truncates.borrow().clone();
            assert_eq!(
                (
                    truncates[0].1.head_entry_id.term,
                    truncates[0].1.head_entry_id.offset
                ),
                (INVALID_TERM, INVALID_OFFSET)
            );
            lc.close().await.unwrap();
        });
    }
}

#[test]
fn test_leader_controller_add_observer_follower() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 5).await.unwrap();
        let request = become_leader_request(5, 3, &[("f1", INVALID_TERM, INVALID_OFFSET)]);
        become_leader_with(&lc, &request).await.unwrap();
        let invalid = (INVALID_TERM, INVALID_OFFSET);

        add_follower(&lc, 5, "f2", invalid, None).await.unwrap();
        // The replication factor has no room for another regular follower
        let err = add_follower(&lc, 5, "f3", invalid, None).await.unwrap_err();
        assert!(matches!(err, LeaderError::AllFollowersAttached), "{err}");

        // But it has for an observer, once
        add_observer(&lc, 5, "observer-1", invalid, None)
            .await
            .unwrap();
        add_observer(&lc, 5, "observer-1", invalid, None)
            .await
            .unwrap();
        add_observer(&lc, 5, "observer-2", invalid, None)
            .await
            .unwrap();
        assert_eq!(lc.state.borrow().observers.len(), 2);

        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_add_observer_follower_of_a_split_child() {
    simulate(async |env| {
        let lc = env.leader(5).await;
        write(&lc, "a").await.unwrap();
        let range = |min, max| {
            oxia_proto::io::oxia::proto::v1::Int32HashRange {
                min_hash_inclusive: min,
                max_hash_inclusive: max,
                ..Default::default()
            }
            .into()
        };
        let request = AddFollowerRequest {
            shard: SHARD,
            term: 5,
            follower_name: b"child-1".to_vec(),
            follower_head_entry_id: EntryId {
                term: INVALID_TERM,
                offset: INVALID_OFFSET,
                ..EntryId::default()
            }
            .into(),
            observer: true,
            target_shard: Some(10),
            split_hash_range: range(0, 100),
            split_parent_hash_range: range(0, 200),
            ..AddFollowerRequest::default()
        };
        let bytes = request.encode_to_vec();
        lc.add_follower(&AddFollowerRequestView::decode_view(&bytes).unwrap())
            .await
            .unwrap();
        assert!(lc.state.borrow().observers.contains_key("child-1:10"));

        env.eventually(|| !env.rpc.snapshots.borrow().is_empty())
            .await;
        let call = env.rpc.snapshots.borrow()[0].clone();
        assert_eq!((call.follower.as_str(), call.shard), ("child-1", 10));
        assert_eq!(
            call.metadata,
            vec![
                (METADATA_SPLIT_HASH_RANGE_MIN, "0".to_owned()),
                (METADATA_SPLIT_HASH_RANGE_MAX, "100".to_owned()),
                (METADATA_SPLIT_PARENT_HASH_RANGE_MIN, "0".to_owned()),
                (METADATA_SPLIT_PARENT_HASH_RANGE_MAX, "200".to_owned()),
            ]
        );

        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_observer_closed_on_new_term() {
    simulate(async |env| {
        let lc = env.leader(5).await;
        let invalid = (INVALID_TERM, INVALID_OFFSET);
        add_observer(&lc, 5, "observer-1", invalid, None)
            .await
            .unwrap();

        new_term(&lc, 6).await.unwrap();
        assert_eq!(lc.term(), 6);
        assert_eq!(lc.status(), ServingStatus::FENCED);
        assert!(lc.state.borrow().observers.is_empty());

        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_freeze() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();

        let response = freeze(&lc, 1, true).await.unwrap();
        assert_eq!(response.head_offset, 0);
        assert_eq!(lc.status(), ServingStatus::LEADER);
        assert_eq!(lc.term(), 1);

        // The writes are refused while frozen, and the head doesn't advance
        let err = write(&lc, "b").await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        assert_eq!(lc.get_status().await.head_offset, 0);

        // The reads go on
        assert_eq!(read_value(&lc, "a").await, Some(b"a".to_vec()));

        let err = freeze(&lc, 99, false).await.unwrap_err();
        assert!(matches!(err, LeaderError::InvalidTerm { .. }), "{err}");

        freeze(&lc, 1, false).await.unwrap();
        let response = write(&lc, "b").await.unwrap();
        assert_eq!(response.puts[0].status, Status::OK);
        assert_eq!(lc.get_status().await.head_offset, 1);

        // A new term clears the freeze, and the fenced shard can't freeze
        new_term(&lc, 2).await.unwrap();
        assert!(!lc.state.borrow().frozen);
        let err = freeze(&lc, 2, true).await.unwrap_err();
        assert!(matches!(err, LeaderError::InvalidStatus { .. }), "{err}");

        lc.close().await.unwrap();
    });
}

/// As Go's `TestLeaderController_FreezeCoversAcceptedWrites`: the write is
/// appended, and not synced, when the freeze comes, whose head offset covers
/// it.
#[test]
fn test_leader_controller_freeze_covers_accepted_writes() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let written = lc.propose_write(puts(vec![put("a", "a")])).await.unwrap();
        assert_eq!(lc.get_status().await.head_offset, INVALID_OFFSET);

        let response = freeze(&lc, 1, true).await.unwrap();
        assert_eq!(response.head_offset, 0);
        written.await.unwrap();

        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_remove_observer() {
    simulate(async |env| {
        let lc = env.leader(5).await;
        let target_shard = 10;
        let invalid = (INVALID_TERM, INVALID_OFFSET);
        add_observer(&lc, 5, "observer-1", invalid, Some(target_shard))
            .await
            .unwrap();
        assert!(lc.state.borrow().observers.contains_key("observer-1:10"));

        remove_observer(&lc, 5, "observer-1", target_shard)
            .await
            .unwrap();
        assert!(lc.state.borrow().observers.is_empty());
        // Idempotent
        remove_observer(&lc, 5, "observer-1", target_shard)
            .await
            .unwrap();

        let err = remove_observer(&lc, 4, "observer-1", target_shard)
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::InvalidTerm { .. }), "{err}");

        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_freeze_fails_when_closed() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.close().await.unwrap();
        let err = freeze(&lc, 1, true).await.unwrap_err();
        assert!(matches!(err, LeaderError::Closed), "{err}");
    });
}

/// A freeze returns once the writes accepted before it are synced: it fails
/// when the sync fails.
#[test]
fn test_leader_controller_freeze_fails_when_the_wal_sync_fails() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let written = lc.propose_write(puts(vec![put("a", "a")])).await.unwrap();
        let fs = roble::Env::fs(env.kv.env()).clone();
        fs.fail_at(1);
        let err = freeze(&lc, 1, true).await.unwrap_err();
        fs.stop_failing();
        assert!(matches!(err, LeaderError::Wal(_)), "{err}");
        drop(written);
        let _ = lc.close().await;
    });
}

#[test]
fn test_leader_controller_become_leader_fails_when_canceled_before_the_wal_is_committed() {
    simulate(async |env| {
        env.append_writes(0..1).await;
        env.rpc.manual_acks.set(true);
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        let request =
            become_leader_request(2, 2, &[("f1", INVALID_TERM, INVALID_OFFSET)]).encode_to_vec();
        let err = lc
            .become_leader(
                &BecomeLeaderRequestView::decode_view(&request).unwrap(),
                ready(()),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::Cancelled), "{err}");
        assert_eq!(err.to_string(), "context canceled");
        assert_eq!(lc.status(), ServingStatus::FENCED);
        assert!(lc.state.borrow().followers.is_empty());
        assert_eq!(env.rpc.open.get(), 0);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_db_provider() {
    simulate(async |env| {
        let db = Rc::new(env.open_db().await);
        let provider = DbProvider {
            db: Rc::downgrade(&db),
            applied_offset: Rc::new(Cell::new(7)),
        };
        assert_eq!(provider.commit_offset(), 7);
        provider.flush_database().await.unwrap();
        Rc::into_inner(db).unwrap().close().await.unwrap();
        provider.flush_database().await.unwrap();
    });
}

#[test]
fn test_leader_controller_notifications() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let (subscription, batches) = env.subscribe(&lc, Some(INVALID_OFFSET));
        env.eventually(|| batches.borrow().len() == 1).await;
        let confirmation = batches.borrow()[0].clone();
        assert_eq!(confirmation.offset, INVALID_OFFSET);
        assert!(confirmation.notifications.is_empty());

        write(&lc, "a").await.unwrap();
        env.eventually(|| batches.borrow().len() == 2).await;
        let batch = batches.borrow()[1].clone();
        assert_eq!(batch.offset, 0);
        assert_eq!(batch.notifications.len(), 1);
        assert_eq!(batch.notifications[0].key.as_deref(), Some(&b"a"[..]));
        let notification = batch.notifications[0].value.as_option().unwrap();
        assert_eq!(notification.r#type, NotificationType::KEY_CREATED);
        assert_eq!(notification.version_id, Some(0));

        env.runtime.sleep(Duration::from_secs(1)).await;
        assert!(!subscription.is_finished());
        drop(subscription);
        lc.close().await.unwrap();
    });
}

/// A read ends while a subscription goes on, which the next write notifies.
/// Not in the Go tests.
#[test]
fn test_leader_controller_read_ends_while_a_subscription_goes_on() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let (subscription, batches) = env.subscribe(&lc, Some(INVALID_OFFSET));
        env.eventually(|| batches.borrow().len() == 1).await;

        let get = GetRequest {
            key: "a".into(),
            ..GetRequest::default()
        };
        assert_eq!(read_all(&lc, vec![get]).await.unwrap().len(), 1);
        write(&lc, "a").await.unwrap();
        env.eventually(|| batches.borrow().len() == 2).await;
        assert_eq!(batches.borrow()[1].offset, 0);

        drop(subscription);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_notifications_resume_echoes_requested_offset() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        for key in ["a", "b", "c"] {
            write(&lc, key).await.unwrap();
        }
        let (_subscription, batches) = env.subscribe(&lc, Some(1));
        env.eventually(|| batches.borrow().len() == 2).await;
        let batches = batches.borrow().clone();
        assert_eq!(batches[0].offset, 1);
        assert!(batches[0].notifications.is_empty());
        assert_eq!(batches[1].offset, 2);
        assert_eq!(batches[1].notifications.len(), 1);
        assert_eq!(batches[1].notifications[0].key.as_deref(), Some(&b"c"[..]));
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_notifications_resume_before_the_first_batch() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let (subscription, batches) = env.subscribe(&lc, Some(-5));
        env.eventually(|| batches.borrow().len() == 1).await;
        assert_eq!(batches.borrow()[0].offset, -5);
        assert!(batches.borrow()[0].notifications.is_empty());
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(batches.borrow().len(), 1);

        write(&lc, "a").await.unwrap();
        env.eventually(|| batches.borrow().len() == 2).await;
        let batches = batches.borrow().clone();
        assert_eq!(batches[1].offset, 0);
        assert_eq!(batches[1].notifications[0].key.as_deref(), Some(&b"a"[..]));
        drop(subscription);
        lc.close().await.unwrap();
    });
}

/// A subscription after the last offset wraps to the first one, as Go's
/// int64 addition: it gets every batch.
#[test]
fn test_leader_controller_notifications_after_the_last_offset_wrap() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        let (subscription, batches) = env.subscribe(&lc, Some(i64::MAX));
        env.eventually(|| batches.borrow().len() == 2).await;
        let batches = batches.borrow().clone();
        assert_eq!(batches[0].offset, i64::MAX);
        assert_eq!(batches[1].offset, 0);
        drop(subscription);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_notifications_resume_after_trimmed() {
    simulate(async |env| {
        let kv = Factory::new(
            StoreEnv::new(env.fs.clone(), env.runtime.clone()),
            FactoryOptions {
                data_dir: "data".into(),
                cache_size_mb: 1,
                use_wal: false,
                sync_data: false,
            },
        )
        .notifications_retention(Duration::from_millis(300));
        let env = Env {
            kv: Rc::new(kv),
            ..env
        };
        let lc = env.leader(1).await;
        for key in ["a", "b", "c"] {
            write(&lc, key).await.unwrap();
        }
        env.eventually(|| lc.db().unwrap().trimmed_notifications_offset() == 2)
            .await;

        let (subscription, batches) = env.subscribe(&lc, Some(0));
        env.eventually(|| batches.borrow().len() == 1).await;
        assert_eq!(batches.borrow()[0].offset, 2);
        assert!(batches.borrow()[0].notifications.is_empty());

        // Dispatch then resumes after the deleted batches
        write(&lc, "d").await.unwrap();
        env.eventually(|| batches.borrow().len() == 2).await;
        let batches = batches.borrow().clone();
        assert_eq!(batches[1].offset, 3);
        assert_eq!(batches[1].notifications[0].key.as_deref(), Some(&b"d"[..]));
        drop(subscription);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_notifications_close_leader() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let (subscription, batches) = env.subscribe(&lc, Some(INVALID_OFFSET));
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(batches.borrow().len(), 1);
        assert!(!subscription.is_finished());

        lc.close().await.unwrap();
        let err = subscription.join(&env).await.unwrap_err();
        assert!(matches!(err, LeaderError::Closed), "{err}");
        assert_eq!(
            ProtocolError::from_status(&GrpcStatus::from(err)),
            Some(ProtocolError::ResourceUnavailable)
        );
    });
}

#[test]
fn test_leader_controller_notifications_new_term() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let (subscription, batches) = env.subscribe(&lc, Some(INVALID_OFFSET));
        env.eventually(|| batches.borrow().len() == 1).await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert!(!subscription.is_finished());

        write(&lc, "a").await.unwrap();
        env.eventually(|| batches.borrow().len() == 2).await;
        assert_eq!(
            batches.borrow()[1].notifications[0].key.as_deref(),
            Some(&b"a"[..])
        );
        drop(subscription);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_notifications_when_not_ready() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let (subscription, _) = env.subscribe(&lc, Some(INVALID_OFFSET));
        let err = subscription.join(&env).await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_notifications_disabled() {
    simulate(async |env| {
        let lc = env.open().await;
        let request = NewTermRequest {
            shard: SHARD,
            term: 1,
            options: NewTermOptions::default().into(),
            ..NewTermRequest::default()
        };
        new_term_with(&lc, &request).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let (subscription, _) = env.subscribe(&lc, Some(INVALID_OFFSET));
        let err = subscription.join(&env).await.unwrap_err();
        assert!(matches!(err, LeaderError::NotificationsNotEnabled), "{err}");
        let status = GrpcStatus::from(err);
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NotificationsNotEnabled)
        );
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_get_notifications_starts_at_the_commit_offset() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        for key in ["a", "b"] {
            write(&lc, key).await.unwrap();
        }
        let (_subscription, batches) = env.subscribe(&lc, None);
        env.eventually(|| !batches.borrow().is_empty()).await;
        assert_eq!(batches.borrow()[0].offset, 1);
        write(&lc, "c").await.unwrap();
        env.eventually(|| batches.borrow().len() == 2).await;
        assert_eq!(batches.borrow()[1].offset, 2);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_get_notifications_fails_when_the_confirmation_fails() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let request = NotificationsRequestView {
            shard: SHARD,
            ..NotificationsRequestView::default()
        };
        let err = lc
            .get_notifications(&request, async |_, _: &[u8]| {
                Err(LeaderError::Db(DbError::UnsupportedControlRequest))
            })
            .await
            .unwrap_err();
        assert!(
            matches!(err, LeaderError::Db(DbError::UnsupportedControlRequest)),
            "{err}"
        );
        lc.close().await.unwrap();
    });
}

pub(crate) type Lc = LeaderController<SimFs, FakeReplicationRpc>;

#[test]
fn test_leader_controller_get_sequence_updates() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.write(puts(vec![sequential(1), sequential(2), sequential(3)]))
            .await
            .unwrap();

        let request = GetSequenceUpdatesRequestView {
            shard: SHARD,
            key: b"a",
            ..GetSequenceUpdatesRequestView::default()
        };
        let mut waiter = lc.get_sequence_updates(&request).await.unwrap();
        let mut key = Vec::new();
        assert!(waiter.receive(&mut key).await);
        assert_eq!(key, format!("a-{:020}", 6).into_bytes());

        lc.write(puts(vec![sequential(5)])).await.unwrap();
        assert!(waiter.receive(&mut key).await);
        assert_eq!(key, format!("a-{:020}", 11).into_bytes());

        lc.close().await.unwrap();
        assert!(!waiter.receive(&mut key).await);
    });
}

#[test]
fn test_leader_controller_get_sequence_updates_not_leader() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let request = GetSequenceUpdatesRequestView {
            shard: SHARD,
            key: b"a",
            ..GetSequenceUpdatesRequestView::default()
        };
        let err = lc.get_sequence_updates(&request).await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_reports_offset_gauges_while_leading() {
    simulate(async |env| {
        let namespace = "leader-offset-gauges";
        let lc = env.open_in(namespace).await;
        let gauges = || {
            (
                kv_metric("oxia_server_leader_head_offset", namespace),
                kv_metric("oxia_server_leader_commit_offset", namespace),
            )
        };
        let wal_last_offset = || Some(lc.wal.last_offset() as f64);

        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        write(&lc, "a").await.unwrap();
        write(&lc, "b").await.unwrap();
        assert_eq!(gauges(), (wal_last_offset(), wal_last_offset()));

        new_term(&lc, 2).await.unwrap();
        assert_eq!(gauges(), (None, None));

        new_term(&lc, 3).await.unwrap();
        become_leader(&lc, 3, 1, &[]).await.unwrap();
        assert_eq!(gauges(), (wal_last_offset(), wal_last_offset()));

        lc.close().await.unwrap();
        assert_eq!(gauges(), (None, None));
    });
}

#[test]
fn test_leader_controller_reports_the_observer_ack_offset_gauge() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let invalid = (INVALID_TERM, INVALID_OFFSET);
        add_observer(&lc, 1, "ack-gauge-observer", invalid, Some(7))
            .await
            .unwrap();
        let labels = ["follower=\"ack-gauge-observer:7\"", "shard=\"1\""];
        let ack_offset = metric("oxia_server_observer_ack_offset_count", &labels);
        assert_eq!(ack_offset, Some(INVALID_OFFSET as f64));

        remove_observer(&lc, 1, "ack-gauge-observer", 7)
            .await
            .unwrap();
        assert_eq!(
            metric("oxia_server_observer_ack_offset_count", &labels),
            None
        );
        lc.close().await.unwrap();
    });
}

/// Not in the Go tests.
#[test]
fn test_leader_controller_reports_the_follower_ack_offset_gauge() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let request = become_leader_request(
            1,
            3,
            &[("ack-gauge-follower", INVALID_TERM, INVALID_OFFSET)],
        );
        become_leader_with(&lc, &request).await.unwrap();
        let labels = ["follower=\"ack-gauge-follower\"", "shard=\"1\""];
        let ack_offset = metric("oxia_server_follower_ack_offset_count", &labels);
        assert_eq!(ack_offset, Some(INVALID_OFFSET as f64));

        new_term(&lc, 2).await.unwrap();
        assert_eq!(
            metric("oxia_server_follower_ack_offset_count", &labels),
            None
        );
        lc.close().await.unwrap();
    });
}

/// Not in the Go tests.
#[test]
fn test_leader_controller_reports_its_checksums_and_write_latency() {
    simulate(async |env| {
        let namespace = "leader-checksums";
        let lc = env.open_in(namespace).await;
        let checksum = [Feature::FEATURE_DB_CHECKSUM];
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &checksum).await.unwrap();
        write(&lc, "a").await.unwrap();

        let mut reader = lc.wal.reader(INVALID_OFFSET).unwrap();
        let mut buf = Vec::new();
        let entry_crc = reader.read_next(&mut buf).await.unwrap().payload_crc;
        assert_eq!(
            kv_metric("oxia_dataserver_wal_checksum_count", namespace),
            Some(f64::from(entry_crc))
        );
        assert!(kv_metric("oxia_dataserver_db_checksum_count", namespace).is_some());
        let writes = kv_metric("oxia_server_leader_write_latency_seconds_count", namespace);
        assert_eq!(writes, Some(2.0));
        lc.close().await.unwrap();
    });
}

/// Not in the Go tests.
#[test]
fn test_leader_controller_reports_the_checksums_of_the_entries_it_replays() {
    simulate(async |env| {
        let namespace = "leader-replayed-checksums";
        let checksum = Feature::FEATURE_DB_CHECKSUM;
        let entry = control_entry(0, feature_enable_values(&[checksum.into()]));
        let wal = env.wal.new_wal(namespace, SHARD, NoProvider).await.unwrap();
        let entry_crc = wal.append_async(&entry, None).await.unwrap();
        wal.sync().await.unwrap();
        wal.close().await.unwrap();

        let lc = env.open_in(namespace).await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[checksum]).await.unwrap();
        assert_eq!(
            kv_metric("oxia_dataserver_wal_checksum_count", namespace),
            Some(f64::from(entry_crc))
        );
        assert!(kv_metric("oxia_dataserver_db_checksum_count", namespace).is_some());
        lc.close().await.unwrap();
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
        assert_eq!(lc.status(), ServingStatus::NOT_MEMBER);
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
                Ok(lc) => lc.close().await.unwrap(),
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
    assert!(wal_errors > 0);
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

#[test]
fn test_leader_controller_new_term_waits_for_pending_syncs() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        let (answer, answered) = oneshot::channel();
        let value = write_entry_value(puts(vec![put("b", "b")]));
        lc.propose(|_| value, Some(answer)).await.unwrap();
        assert_eq!(lc.wal.last_offset(), 0);

        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 1));
        let err = answered.await.unwrap().unwrap_err();
        assert!(
            matches!(err, LeaderError::NotApplied { offset: 1 }),
            "{err}"
        );

        become_leader(&lc, 2, 1, &[]).await.unwrap();
        write(&lc, "c").await.unwrap();
        for key in ["a", "b", "c"] {
            assert_eq!(read_value(&lc, key).await, Some(key.as_bytes().to_vec()));
        }
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_new_term_fails_when_the_term_cant_be_stored() {
    let mut not_stored = 0;
    for_each_failing_op(|n| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            let (fenced, failed) = env.failing_at(n, async || new_term(&lc, 2).await).await;
            if fenced.is_err() && lc.term() == 1 {
                not_stored += 1;
                assert_eq!(lc.status(), ServingStatus::LEADER);
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert!(not_stored > 0);
}

#[test]
fn test_leader_controller_new_term_fails_when_the_wal_sync_fails() {
    let mut errors = 0;
    for_each_failing_op(|n| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            let value = write_entry_value(puts(vec![put("a", "a")]));
            lc.propose(|_| value, None).await.unwrap();

            let (fenced, failed) = env.failing_at(n, async || new_term(&lc, 2).await).await;
            if let Err(err) = fenced
                && lc.term() == 2
            {
                assert!(matches!(err, LeaderError::Wal(_)), "{err}");
                errors += 1;
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert!(errors > 0);
}

#[test]
fn test_leader_controller_new_term_fails_when_the_head_entry_cant_be_read() {
    let mut errors = 0;
    for_each_failing_op(|n| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            write(&lc, "a").await.unwrap();
            lc.close().await.unwrap();
            let lc = env.open().await;

            let (fenced, failed) = env.failing_at(n, async || new_term(&lc, 2).await).await;
            if let Err(LeaderError::Wal(_)) = fenced
                && lc.term() == 2
            {
                errors += 1;
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert!(errors > 0);
}

#[test]
fn test_get_log_state_fails_when_the_commit_offset_cant_be_read() {
    let (mut db_errors, mut wal_errors) = (0, 0);
    for_each_failing_op(|n| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            write(&lc, "a").await.unwrap();
            lc.close().await.unwrap();
            let db = env.cold().open_db().await;
            db.update_term(2, &TermOptions::default(), 0).await.unwrap();
            let wal = env.wal.new_wal(NAMESPACE, SHARD, NoProvider).await.unwrap();

            let (state, failed) = env
                .failing_at(n, async || get_log_state::<_, LeaderError>(&wal, &db).await)
                .await;
            match state {
                Ok((head, commit_offset)) => assert_eq!((head.offset, commit_offset), (0, 0)),
                Err(LeaderError::Db(_)) => db_errors += 1,
                Err(LeaderError::Wal(_)) => wal_errors += 1,
                Err(err) => panic!("{err}"),
            }
            wal.close().await.unwrap();
            db.close().await.unwrap();
            failed
        })
    });
    assert!(db_errors > 0);
    assert!(wal_errors > 0);
}

#[test]
fn test_leader_controller_crash_after_wal_trim() {
    simulate(async |env| {
        let env = Env {
            wal: wal::Factory::new(env.fs.clone(), env.runtime.clone(), trimmed_wal_options()),
            ..env
        };
        let lc = env.leader(1).await;
        let value = "v".repeat(500);
        for i in 0..20 {
            lc.write(puts(vec![put(format!("key-{i:02}"), &value)]))
                .await
                .unwrap();
        }
        env.runtime.sleep(Duration::from_secs(2 * 3600)).await;
        env.eventually(|| lc.wal.first_offset() == 19).await;

        env.fs.crash();
        std::mem::forget(lc);
        let env = env.cold();
        let env = Env {
            wal: wal::Factory::new(env.fs.clone(), env.runtime.clone(), trimmed_wal_options()),
            ..env
        };
        let lc = env.open().await;
        assert!(lc.wal.first_offset() > 0);
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        for i in 0..20 {
            let key = format!("key-{i:02}");
            assert_eq!(
                read_value(&lc, &key).await,
                Some(value.as_bytes().to_vec()),
                "{key}"
            );
        }
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_wal_recovery_with_corrupted_entry() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        for i in 0..3 {
            write(&lc, &format!("key-{i}")).await.unwrap();
        }
        let entry = LogEntry {
            term: 1,
            offset: 3,
            value: b"value".to_vec(),
            ..LogEntry::default()
        };
        lc.wal.append(&entry).await.unwrap();
        lc.close().await.unwrap();

        env.corrupt_wal_entry(3).await;
        let lc = env.open().await;
        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 2));
        lc.close().await.unwrap();

        env.corrupt_wal_entry(1).await;
        let Err(err) = env.try_open().await else {
            panic!("the open succeeded");
        };
        assert!(
            matches!(err, LeaderError::Wal(WalError::Recovery { .. })),
            "{err}"
        );
        env.open_db().await.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_fails_when_the_wal_or_the_database_cant_be_read() {
    let (mut wal_errors, mut db_errors) = (0, 0);
    for_each_failing_op(|n| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            write(&lc, "a").await.unwrap();
            for _ in 0..300 {
                create_session(&lc, 60_000).await.unwrap();
            }
            new_term(&lc, 2).await.unwrap();
            lc.close().await.unwrap();
            let env = env.cold();
            let lc = env.open().await;

            let (led, failed) = env
                .failing_at(n, async || become_leader(&lc, 2, 1, &[]).await)
                .await;
            match led {
                Ok(()) => assert_eq!(lc.status(), ServingStatus::LEADER),
                Err(LeaderError::Wal(_)) => wal_errors += 1,
                Err(LeaderError::Db(_)) => db_errors += 1,
                Err(err) => panic!("{err}"),
            }
            if lc.status() != ServingStatus::LEADER {
                assert_released(&lc);
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert!(wal_errors > 0);
    assert!(db_errors > 0);
}

#[test]
fn test_leader_controller_become_leader_fails_when_the_wal_entries_cant_be_read() {
    let mut errors = 0;
    for_each_failing_op(|n| {
        simulate(async |env| {
            env.append_writes(0..3).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();

            let (led, failed) = env
                .failing_at(n, async || become_leader(&lc, 2, 1, &[]).await)
                .await;
            if let Err(err) = led {
                assert!(matches!(err, LeaderError::Wal(_)), "{err}");
                assert_released(&lc);
                errors += 1;
            } else {
                assert_eq!(read_value(&lc, "key-2").await, Some(b"v".to_vec()));
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert!(errors > 0);
}

#[test]
fn test_leader_controller_become_leader_fails_when_the_feature_enable_fails_to_append() {
    let mut errors = 0;
    for_each_failing_op(|n| {
        simulate(async |env| {
            let lc = env.open().await;
            new_term(&lc, 1).await.unwrap();

            let checksum = [Feature::FEATURE_DB_CHECKSUM];
            let (led, failed) = env
                .failing_at(n, async || become_leader(&lc, 1, 1, &checksum).await)
                .await;
            if let Err(err) = led {
                assert!(matches!(err, LeaderError::Wal(_)), "{err}");
                assert_released(&lc);
                assert!(!lc.is_feature_enabled(Feature::FEATURE_DB_CHECKSUM));
                errors += 1;
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert!(errors > 0);
}

#[test]
fn test_leader_controller_become_leader_fails_when_the_term_entry_cant_be_appended() {
    let mut errors = 0;
    for_each_failing_op(|n| {
        simulate(async |env| {
            env.append_writes(0..1).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();
            let entries_before = lc.wal.last_offset();

            let (led, failed) = env
                .failing_at(n, async || become_leader(&lc, 2, 1, &[]).await)
                .await;
            if let Err(err) = led {
                assert!(matches!(err, LeaderError::Wal(_)), "{err}");
                assert_eq!(lc.status(), ServingStatus::FENCED);
                if lc.wal.last_offset() == entries_before {
                    errors += 1;
                }
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert!(errors > 0);
}

#[test]
fn test_leader_controller_become_leader_releases_the_term_it_fails_to_lead() {
    simulate(async |env| {
        env.append_writes(0..1).await;
        env.rpc.manual_acks.set(true);
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        let request =
            become_leader_request(2, 2, &[("f1", INVALID_TERM, INVALID_OFFSET)]).encode_to_vec();
        let err = lc
            .become_leader(
                &BecomeLeaderRequestView::decode_view(&request).unwrap(),
                ready(()),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::Cancelled), "{err}");
        assert_released(&lc);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_keeps_the_orphaned_ephemerals_when_their_delete_fails() {
    let mut kept = 0;
    for_each_failing_op(|n| {
        simulate(async |env| {
            let lc = env.open_with(Encoder::Natural).await;
            new_term(&lc, 1).await.unwrap();
            become_leader(&lc, 1, 1, &[]).await.unwrap();
            let session = create_session(&lc, 60_000).await.unwrap();
            let ephemeral = PutRequest {
                session_id: Some(session),
                ..put("a", "a")
            };
            lc.write(puts(vec![ephemeral])).await.unwrap();
            close_session(&lc, session).await.unwrap();
            assert!(lc.value_of(b"a").await.is_some());
            new_term(&lc, 2).await.unwrap();

            let (led, failed) = env
                .failing_at(n, async || become_leader(&lc, 2, 1, &[]).await)
                .await;
            if led.is_ok() {
                env.runtime.sleep(Duration::from_secs(1)).await;
                if lc.value_of(b"a").await.is_some() {
                    kept += 1;
                    assert_eq!(lc.status(), ServingStatus::LEADER);
                    new_term(&lc, 3).await.unwrap();
                    become_leader(&lc, 3, 1, &[]).await.unwrap();
                    env.runtime.sleep(Duration::from_secs(1)).await;
                    assert!(lc.value_of(b"a").await.is_none());
                }
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert!(kept > 0);
}

#[test]
fn test_leader_controller_add_follower_fails_when_the_wal_cant_be_read() {
    let mut errors = 0;
    for_each_failing_op(|n| {
        simulate(async |env| {
            let lc = env.leader_with_term_history().await;
            lc.close().await.unwrap();
            let lc = env.open().await;
            new_term(&lc, 3).await.unwrap();
            become_leader(&lc, 3, 2, &[]).await.unwrap();

            let (added, failed) = env
                .failing_at(n, async || add_follower(&lc, 3, "f1", (1, 1), None).await)
                .await;
            if let Err(err) = added {
                assert!(matches!(err, LeaderError::Wal(_)), "{err}");
                assert!(env.rpc.truncates.borrow().is_empty());
                assert!(lc.state.borrow().followers.is_empty());
                errors += 1;
            }
            let _ = lc.close().await;
            failed
        })
    });
    assert!(errors > 0);
}

#[test]
fn test_no_op_value_is_a_write_without_operations() {
    let value = LogEntryValue::decode_from_slice(NO_OP_VALUE).unwrap();
    let expected = LogEntryValue {
        value: WriteRequests {
            writes: vec![WriteRequest::default()],
            ..WriteRequests::default()
        }
        .into(),
        ..LogEntryValue::default()
    };
    assert_eq!(value, expected);
}

#[test]
fn test_leader_controller_concurrent_proposals_and_state_changes() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let done = Rc::new(Cell::new(false));
        let acked = Rc::new(RefCell::new(Vec::new()));
        let mut tasks = Vec::new();
        for writer in 0..8 {
            let (lc, done, acked) = (Rc::clone(&lc), Rc::clone(&done), Rc::clone(&acked));
            let runtime = env.runtime.clone();
            tasks.push(env.runtime.spawn(async move {
                for i in 0.. {
                    if done.get() {
                        break;
                    }
                    runtime.sleep(Duration::from_millis(1)).await;
                    let key = format!("{writer}-{i:07}");
                    match lc.write(puts(vec![put(&key, &key)])).await {
                        Ok(response) => {
                            assert_eq!(response.puts[0].status, Status::OK);
                            acked.borrow_mut().push(key);
                        }
                        Err(err) => assert_proposal_error(&err),
                    }
                }
            }));
        }
        tasks.push(env.runtime.spawn({
            let (lc, done, runtime) = (Rc::clone(&lc), Rc::clone(&done), env.runtime.clone());
            async move {
                while !done.get() {
                    runtime.sleep(Duration::from_millis(1)).await;
                    let timeout = MIN_SESSION_TIMEOUT.as_millis() as u32;
                    match create_session(&lc, timeout).await {
                        Ok(session) => {
                            if let Err(err) = close_session(&lc, session).await
                                && !matches!(
                                    err,
                                    LeaderError::Session(SessionError::SessionNotFound)
                                )
                            {
                                assert_proposal_error(&err);
                            }
                        }
                        Err(err) => assert_proposal_error(&err),
                    }
                }
            }
        }));
        for reader in 0..4 {
            let (lc, done, acked) = (Rc::clone(&lc), Rc::clone(&done), Rc::clone(&acked));
            let runtime = env.runtime.clone();
            tasks.push(env.runtime.spawn(async move {
                for i in reader.. {
                    if done.get() {
                        break;
                    }
                    runtime.sleep(Duration::from_millis(1)).await;
                    let key = {
                        let acked = acked.borrow();
                        if acked.is_empty() {
                            continue;
                        }
                        acked[i * 7919 % acked.len()].clone()
                    };
                    let get = GetRequest {
                        key: key.as_bytes().to_vec(),
                        include_value: true,
                        ..GetRequest::default()
                    };
                    match read_all(&lc, vec![get]).await {
                        Ok(results) => {
                            assert_eq!(results.len(), 1);
                            assert_eq!(results[0].status, Status::OK, "{key}");
                            assert_eq!(results[0].value.as_deref(), Some(key.as_bytes()));
                        }
                        Err(err) => assert!(matches!(err, LeaderError::NotLeader), "{err}"),
                    }
                }
            }));
        }
        tasks.push(env.runtime.spawn({
            let (lc, done, runtime) = (Rc::clone(&lc), Rc::clone(&done), env.runtime.clone());
            async move {
                while !done.get() {
                    lc.get_status().await;
                    runtime.sleep(Duration::from_millis(1)).await;
                }
            }
        }));

        let mut heads = Vec::new();
        let mut term = 1;
        for round in 0..50 {
            env.runtime
                .sleep(Duration::from_millis(round % 7 * 3))
                .await;
            if round % 2 == 0 {
                let frozen = freeze(&lc, term, true).await.unwrap();
                env.runtime.sleep(Duration::from_millis(1)).await;
                assert_eq!(lc.get_status().await.head_offset, frozen.head_offset);
                freeze(&lc, term, false).await.unwrap();
            }
            term += 1;
            let response = new_term(&lc, term).await.unwrap();
            heads.push((term, head(&response)));
            become_leader(&lc, term, 1, &[]).await.unwrap();
        }
        done.set(true);
        for task in tasks {
            task.await;
        }

        let acked = acked.borrow().clone();
        assert!(!acked.is_empty());
        for key in &acked {
            assert_eq!(read_value(&lc, key).await, Some(key.as_bytes().to_vec()));
        }
        let entries = entries(&lc).await;
        for (term, (_, head_offset)) in heads {
            for entry in entries.iter().filter(|entry| entry.offset > head_offset) {
                assert!(
                    entry.term >= term,
                    "{entry:?} after the head of term {term}"
                );
            }
        }
        lc.close().await.unwrap();
    });
}

pub(crate) struct Env {
    pub(crate) kv: Rc<Factory<SimFs>>,
    pub(crate) fs: SimFs,
    wal: wal::Factory<SimFs>,
    pub(crate) runtime: Runtime,
    pub(crate) rpc: Rc<FakeReplicationRpc>,
}

impl Env {
    pub(crate) async fn open(&self) -> Rc<Lc> {
        self.open_with(Encoder::Hierarchical).await
    }

    /// A leader of the shard of `namespace`, whose metrics no other test's
    /// share.
    pub(crate) async fn open_in(&self, namespace: &str) -> Rc<Lc> {
        LeaderController::open(
            &self.kv,
            &self.wal,
            self.runtime.clone(),
            Rc::clone(&self.rpc),
            namespace,
            SHARD,
            Some(Encoder::Hierarchical),
        )
        .await
        .unwrap()
    }

    pub(crate) async fn open_with(&self, key_sorting: Encoder) -> Rc<Lc> {
        LeaderController::open(
            &self.kv,
            &self.wal,
            self.runtime.clone(),
            Rc::clone(&self.rpc),
            NAMESPACE,
            SHARD,
            Some(key_sorting),
        )
        .await
        .unwrap()
    }

    pub(crate) async fn open_cold(&self) -> Rc<Lc> {
        let kv = Factory::new(
            StoreEnv::new(self.fs.clone(), self.runtime.clone()),
            FactoryOptions {
                data_dir: "data".into(),
                cache_size_mb: 1,
                use_wal: false,
                sync_data: false,
            },
        );
        LeaderController::open(
            &Rc::new(kv),
            &self.wal,
            self.runtime.clone(),
            Rc::clone(&self.rpc),
            NAMESPACE,
            SHARD,
            Some(Encoder::Hierarchical),
        )
        .await
        .unwrap()
    }

    async fn cold_leader(&self) -> Rc<Lc> {
        let lc = self.reopen_cold(self.leader(1).await).await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        lc
    }

    async fn reopen_cold(&self, lc: Rc<Lc>) -> Rc<Lc> {
        let value = "v".repeat(1024);
        for i in 0..200 {
            let request = puts(vec![put(format!("k{i:03}"), &value)]);
            lc.write(request).await.unwrap();
        }
        Rc::into_inner(lc).unwrap().close().await.unwrap();
        self.open_cold().await
    }

    async fn follower_db(&self, lc: &Lc, follower: &str) -> Db<SimFs> {
        let last = lc.wal.last_offset();
        self.eventually(|| self.rpc.sent(follower).contains(&last))
            .await;
        let db = Db::open(&self.kv, follower, SHARD, Some(Encoder::Hierarchical))
            .await
            .unwrap();
        let mut callback = WrapperUpdateCallback::default();
        let mut applied = INVALID_OFFSET;
        for entry in self.rpc.entries(follower) {
            if entry.offset <= applied {
                continue;
            }
            assert_eq!(entry.offset, applied + 1);
            let bytes = entry.encode_to_vec();
            let view = LogEntryView::decode_view(&bytes).unwrap();
            apply_log_entry(&db, &view, &mut callback, &mut WriteResponse::default())
                .await
                .unwrap();
            applied = entry.offset;
        }
        db
    }

    async fn assert_same_as(&self, lc: &Lc, follower: &Db<SimFs>) {
        let db = lc.db().unwrap();
        for key in ["k000", "k100", "k101", "k199"] {
            assert_eq!(get(&db, key).await, get(follower, key).await, "{key}");
        }
        assert_eq!(db.checksum(), follower.checksum());
    }

    async fn leader(&self, term: i64) -> Rc<Lc> {
        let lc = self.open().await;
        new_term(&lc, term).await.unwrap();
        become_leader(&lc, term, 1, &[]).await.unwrap();
        lc
    }

    /// The leader of term 1, of replication factor 1, with the key sorting
    /// `key_sorting`, whose ensemble supports `features`.
    async fn leader_with(&self, key_sorting: Encoder, features: &[Feature]) -> Rc<Lc> {
        let lc = self.open_with(key_sorting).await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, features).await.unwrap();
        lc
    }

    pub(crate) async fn open_db(&self) -> Db<SimFs> {
        Db::open(&self.kv, NAMESPACE, SHARD, Some(Encoder::Hierarchical))
            .await
            .unwrap()
    }

    pub(crate) async fn open_cold_db(&self) -> Db<SimFs> {
        let kv = Factory::new(
            StoreEnv::new(self.fs.clone(), self.runtime.clone()),
            FactoryOptions {
                data_dir: "data".into(),
                cache_size_mb: 1,
                use_wal: false,
                sync_data: false,
            },
        );
        Db::open(&kv, NAMESPACE, SHARD, Some(Encoder::Hierarchical))
            .await
            .unwrap()
    }

    pub(crate) async fn eventually(&self, condition: impl Fn() -> bool) {
        for _ in 0..1000 {
            if condition() {
                return;
            }
            self.runtime.sleep(Duration::from_millis(10)).await;
        }
        panic!("the condition never held");
    }

    async fn update_term(&self, term: i64) {
        let db = self.open_db().await;
        db.update_term(term, &TermOptions::default(), 0)
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    async fn apply(&self, entry: &LogEntry) {
        let db = self.open_db().await;
        let bytes = entry.encode_to_vec();
        let view = LogEntryView::decode_view(&bytes).unwrap();
        apply_log_entry(&db, &view, &mut NoOpCallback, &mut WriteResponse::default())
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    async fn append_writes(&self, offsets: std::ops::Range<i64>) {
        for offset in offsets {
            let request = puts(vec![put(format!("key-{offset}"), "v")]);
            self.append(&write_entry(offset, request)).await;
        }
    }

    async fn append(&self, entry: &LogEntry) {
        let wal = self
            .wal
            .new_wal(NAMESPACE, SHARD, NoProvider)
            .await
            .unwrap();
        wal.append(entry).await.unwrap();
        wal.close().await.unwrap();
    }
}

pub(crate) struct NoProvider;

impl CommitOffsetProvider for NoProvider {
    fn commit_offset(&self) -> i64 {
        INVALID_OFFSET
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }
}

pub(crate) fn simulate<T>(test: impl AsyncFnOnce(Env) -> T) -> T {
    let simulation = Simulation::new(1);
    let fs = SimFs::new();
    let runtime = simulation.runtime();
    let kv = Factory::new(
        StoreEnv::new(fs.clone(), runtime.clone()),
        FactoryOptions {
            data_dir: "data".into(),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        },
    );
    let wal = wal::Factory::new(
        fs.clone(),
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: "wal".into(),
            log: wal::Options {
                segment_size: 128 * 1024,
                sync_data: true,
            },
            ..wal::FactoryOptions::default()
        },
    );
    crate::tests::logged(|| {
        simulation.block_on(test(Env {
            kv: Rc::new(kv),
            fs,
            wal,
            runtime,
            rpc: Rc::default(),
        }))
    })
}

pub(crate) async fn new_term(lc: &Lc, term: i64) -> Result<NewTermResponse, LeaderError> {
    let request = NewTermRequest {
        shard: SHARD,
        term,
        ..NewTermRequest::default()
    };
    new_term_with(lc, &request).await
}

async fn new_term_with(lc: &Lc, request: &NewTermRequest) -> Result<NewTermResponse, LeaderError> {
    let bytes = request.encode_to_vec();
    lc.new_term(&NewTermRequestView::decode_view(&bytes).unwrap())
        .await
}

fn become_leader_request(
    term: i64,
    replication_factor: u32,
    followers: &[(&str, i64, i64)],
) -> BecomeLeaderRequest {
    BecomeLeaderRequest {
        shard: SHARD,
        term,
        replication_factor,
        follower_maps: followers
            .iter()
            .map(|(name, term, offset)| {
                let head = EntryId {
                    term: *term,
                    offset: *offset,
                    ..EntryId::default()
                };
                ((*name).to_owned(), head)
            })
            .collect(),
        ..BecomeLeaderRequest::default()
    }
}

pub(crate) async fn become_leader(
    lc: &Lc,
    term: i64,
    replication_factor: u32,
    features: &[Feature],
) -> Result<(), LeaderError> {
    let request = BecomeLeaderRequest {
        features_supported: features.iter().map(|f| (*f).into()).collect(),
        ..become_leader_request(term, replication_factor, &[])
    };
    become_leader_with(lc, &request).await
}

async fn become_leader_with(lc: &Lc, request: &BecomeLeaderRequest) -> Result<(), LeaderError> {
    let bytes = request.encode_to_vec();
    lc.become_leader(
        &BecomeLeaderRequestView::decode_view(&bytes).unwrap(),
        pending(),
    )
    .await
}

async fn delete_shard(lc: &Lc, term: i64) -> Result<(), LeaderError> {
    let request = DeleteShardRequest {
        namespace: NAMESPACE.into(),
        shard: SHARD,
        term,
        ..DeleteShardRequest::default()
    };
    let bytes = request.encode_to_vec();
    lc.delete_shard(&DeleteShardRequestView::decode_view(&bytes).unwrap())
        .await
}

fn head(response: &NewTermResponse) -> (i64, i64) {
    (response.head_entry_id.term, response.head_entry_id.offset)
}

fn next_offset(lc: &Lc) -> i64 {
    lc.state
        .borrow()
        .leading
        .as_ref()
        .unwrap()
        .tracker
        .peek_next_offset()
}

pub(crate) async fn get(db: &Db<SimFs>, key: &str) -> GetResponse {
    let request = GetRequest {
        key: key.into(),
        include_value: true,
        comparison_type: KeyComparisonType::EQUAL.into(),
        ..GetRequest::default()
    };
    get_with(db, &request).await
}

async fn get_with(db: &Db<SimFs>, request: &GetRequest) -> GetResponse {
    let bytes = request.encode_to_vec();
    let view = GetRequestView::decode_view(&bytes).unwrap();
    let mut response = GetResponse::default();
    db.get(&view, &mut GetBuf::new(), &mut response)
        .await
        .unwrap();
    response
}

pub(crate) fn capture_logs(run: impl FnOnce()) -> Vec<String> {
    capture_logs_at(tracing::Level::INFO, run)
}

fn capture_logs_at(level: tracing::Level, run: impl FnOnce()) -> Vec<String> {
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_max_level(level)
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    logs.text()
        .lines()
        .filter(|line| line.contains(" oxia_dataserver::controller::lead::leader_controller"))
        .map(|line| line.trim_start().to_owned())
        .collect()
}

async fn write(lc: &Lc, key: &str) -> Result<WriteResponse, LeaderError> {
    lc.write(puts(vec![put(key, key)])).await
}

pub(crate) async fn read_all(
    lc: &Lc,
    gets: Vec<GetRequest>,
) -> Result<Vec<GetResponse>, LeaderError> {
    let request = ReadRequest {
        shard: Some(SHARD),
        gets,
        ..ReadRequest::default()
    };
    let bytes = request.encode_to_vec();
    let view = ReadRequestView::decode_view(&bytes).unwrap();
    let mut results = Vec::new();
    lc.read(&view, async |response: &GetResponse| {
        results.push(response.clone());
        Ok(())
    })
    .await?;
    Ok(results)
}

/// The response of `get`, read alone.
async fn read_one(lc: &Lc, get: GetRequest) -> GetResponse {
    let responses = read_all(lc, vec![get]).await.unwrap();
    let [response]: [GetResponse; 1] = responses.try_into().unwrap();
    response
}

type BlockedRead = (
    oneshot::Receiver<()>,
    oneshot::Sender<()>,
    JoinHandle<Result<usize, LeaderError>>,
);

fn blocked_read(env: &Env, lc: &Rc<Lc>) -> BlockedRead {
    let (started, read_started) = oneshot::channel();
    let (release, released) = oneshot::channel::<()>();
    let read = env.runtime.spawn({
        let lc = Rc::clone(lc);
        async move {
            let request = ReadRequest {
                shard: Some(SHARD),
                gets: vec![get_value("a"), get_value("a")],
                ..ReadRequest::default()
            };
            let bytes = request.encode_to_vec();
            let view = ReadRequestView::decode_view(&bytes).unwrap();
            let (mut started, mut released) = (Some(started), Some(released));
            let mut count = 0;
            lc.read(&view, async |_: &GetResponse| {
                count += 1;
                if let Some(started) = started.take() {
                    started.send(()).unwrap();
                    released.take().unwrap().await.unwrap();
                }
                Ok(())
            })
            .await
            .map(|()| count)
        }
    });
    (read_started, release, read)
}

async fn list(lc: &Lc, start: &str, end: &str, end_inclusive: bool) -> Vec<String> {
    let request = ListRequestView {
        start_inclusive: start.as_bytes(),
        end_exclusive: end.as_bytes(),
        end_inclusive,
        ..ListRequestView::default()
    };
    list_with(lc, &request).await
}

async fn range_scan(lc: &Lc, start: &str, end: &str, end_inclusive: bool) -> Vec<GetResponse> {
    let request = RangeScanRequestView {
        start_inclusive: start.as_bytes(),
        end_exclusive: end.as_bytes(),
        end_inclusive,
        ..RangeScanRequestView::default()
    };
    range_scan_with(lc, &request).await
}

async fn index_list(lc: &Lc, index: &str, start: &str, end: &str) -> Vec<String> {
    let request = ListRequestView {
        start_inclusive: start.as_bytes(),
        end_exclusive: end.as_bytes(),
        secondary_index_name: Some(index.as_bytes()),
        ..ListRequestView::default()
    };
    list_with(lc, &request).await
}

async fn index_range_scan(lc: &Lc, index: &str, start: &str, end: &str) -> Vec<GetResponse> {
    let request = RangeScanRequestView {
        start_inclusive: start.as_bytes(),
        end_exclusive: end.as_bytes(),
        secondary_index_name: Some(index.as_bytes()),
        ..RangeScanRequestView::default()
    };
    range_scan_with(lc, &request).await
}

async fn list_with(lc: &Lc, request: &ListRequestView<'_>) -> Vec<String> {
    let mut keys = Vec::new();
    lc.list(request, async |key: &[u8]| {
        keys.push(String::from_utf8(key.to_vec()).unwrap());
        Ok(())
    })
    .await
    .unwrap();
    keys
}

async fn range_scan_with(lc: &Lc, request: &RangeScanRequestView<'_>) -> Vec<GetResponse> {
    let mut records = Vec::new();
    lc.range_scan(request, async |record: &GetResponse| {
        records.push(record.clone());
        Ok(())
    })
    .await
    .unwrap();
    records
}

fn scanned_keys(records: Vec<GetResponse>) -> Vec<String> {
    records
        .into_iter()
        .map(|record| String::from_utf8(record.key.unwrap()).unwrap())
        .collect()
}

fn indexed_puts() -> WriteRequest {
    let indexed = ["/a", "/b", "/c", "/d", "/e"]
        .into_iter()
        .enumerate()
        .map(|(i, key)| PutRequest {
            secondary_indexes: vec![SecondaryIndex {
                index_name: b"my-idx".to_vec(),
                secondary_key: i.to_string().into_bytes(),
                ..SecondaryIndex::default()
            }],
            ..put(key, i.to_string())
        })
        .collect();
    puts(indexed)
}

fn delete(key: &str) -> WriteRequest {
    WriteRequest {
        deletes: vec![DeleteRequest {
            key: key.as_bytes().to_vec(),
            ..DeleteRequest::default()
        }],
        ..WriteRequest::default()
    }
}

fn delete_range(start: &str, end: &str) -> WriteRequest {
    WriteRequest {
        delete_ranges: vec![DeleteRangeRequest {
            start_inclusive: start.as_bytes().to_vec(),
            end_exclusive: end.as_bytes().to_vec(),
            ..DeleteRangeRequest::default()
        }],
        ..WriteRequest::default()
    }
}

async fn entries(lc: &Lc) -> Vec<LogEntry> {
    let mut reader = lc.wal.reader(INVALID_OFFSET).unwrap();
    let mut buf = Vec::new();
    let mut entries = Vec::new();
    while reader.has_next() {
        let record = reader.read_next(&mut buf).await.unwrap();
        entries.push(LogEntry::decode_from_slice(record.payload).unwrap());
    }
    entries
}

fn feature_enable_values(features: &[EnumValue<Feature>]) -> ControlRequest {
    ControlRequest {
        value: FeatureEnableRequest {
            features: features.to_vec(),
            ..FeatureEnableRequest::default()
        }
        .into(),
        ..ControlRequest::default()
    }
}

impl Env {
    /// Seeds the shard with the writes 0 to 9 in its database, of term
    /// `db_term`, and in its log from `wal_first_offset`, if not -1: those
    /// before `wal_term_two_offset` of term 1, the others of term 2.
    async fn seed(&self, wal_first_offset: i64, wal_term_two_offset: i64, db_term: i64) {
        for offset in 0..10 {
            let mut entry = write_entry(offset, puts(vec![put("my-key", "")]));
            entry.term = if offset < wal_term_two_offset { 1 } else { 2 };
            if wal_first_offset != INVALID_OFFSET && offset >= wal_first_offset {
                self.append(&entry).await;
            }
            self.apply(&entry).await;
        }
        self.update_term(db_term).await;
    }

    async fn leader_with_wal_after(
        &self,
        wal_first_offset: i64,
        wal_term_two_offset: i64,
    ) -> Rc<Lc> {
        self.seed(wal_first_offset, wal_term_two_offset, 2).await;
        let lc = self.open().await;
        new_term(&lc, 3).await.unwrap();
        lc
    }

    /// The leader of term 3, of replication factor 2 and without followers,
    /// whose log holds the entries 0 and 1 of term 1 and the entry 2 of term
    /// 2, all committed.
    async fn leader_with_term_history(&self) -> Rc<Lc> {
        let lc = self.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        write(&lc, "a").await.unwrap();
        write(&lc, "b").await.unwrap();
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        write(&lc, "c").await.unwrap();
        new_term(&lc, 3).await.unwrap();
        become_leader(&lc, 3, 2, &[]).await.unwrap();
        lc
    }

    /// Checks the first entry that `follower` gets, or that it gets none for
    /// -1, as it needs a snapshot.
    async fn check_first_append(&self, follower: &str, first_append: i64) {
        if first_append == INVALID_OFFSET {
            self.runtime.sleep(Duration::from_secs(1)).await;
            assert!(
                self.rpc.entries(follower).is_empty(),
                "the follower got entries"
            );
            assert!(
                self.rpc
                    .snapshots
                    .borrow()
                    .iter()
                    .any(|call| call.follower == follower),
                "the follower got no snapshot"
            );
            return;
        }
        self.eventually(|| !self.rpc.entries(follower).is_empty())
            .await;
        assert_eq!(self.rpc.entries(follower)[0].offset, first_append);
    }
}

pub(crate) async fn new_term_with_features(lc: &Lc, term: i64, features: &[Feature]) {
    let request = NewTermRequest {
        shard: SHARD,
        term,
        options: NewTermOptions {
            enable_notifications: true,
            features: features.iter().map(|f| (*f).into()).collect(),
            ..NewTermOptions::default()
        }
        .into(),
        ..NewTermRequest::default()
    };
    new_term_with(lc, &request).await.unwrap();
}

pub(crate) async fn add_follower(
    lc: &Lc,
    term: i64,
    follower: &str,
    (head_term, head_offset): (i64, i64),
    commit_offset: Option<i64>,
) -> Result<(), LeaderError> {
    let request = AddFollowerRequest {
        shard: SHARD,
        term,
        follower_name: follower.as_bytes().to_vec(),
        follower_head_entry_id: EntryId {
            term: head_term,
            offset: head_offset,
            ..EntryId::default()
        }
        .into(),
        follower_commit_offset: commit_offset,
        ..AddFollowerRequest::default()
    };
    let bytes = request.encode_to_vec();
    lc.add_follower(&AddFollowerRequestView::decode_view(&bytes).unwrap())
        .await
}

async fn add_observer(
    lc: &Lc,
    term: i64,
    follower: &str,
    (head_term, head_offset): (i64, i64),
    target_shard: Option<i64>,
) -> Result<(), LeaderError> {
    let request = AddFollowerRequest {
        shard: SHARD,
        term,
        follower_name: follower.as_bytes().to_vec(),
        follower_head_entry_id: EntryId {
            term: head_term,
            offset: head_offset,
            ..EntryId::default()
        }
        .into(),
        observer: true,
        target_shard,
        ..AddFollowerRequest::default()
    };
    let bytes = request.encode_to_vec();
    lc.add_follower(&AddFollowerRequestView::decode_view(&bytes).unwrap())
        .await
}

pub(crate) async fn freeze(
    lc: &Lc,
    term: i64,
    frozen: bool,
) -> Result<FreezeShardResponse, LeaderError> {
    let request = FreezeShardRequest {
        shard: SHARD,
        term,
        frozen,
        ..FreezeShardRequest::default()
    };
    let bytes = request.encode_to_vec();
    lc.freeze(&FreezeShardRequestView::decode_view(&bytes).unwrap())
        .await
}

async fn remove_observer(
    lc: &Lc,
    term: i64,
    follower: &str,
    target_shard: i64,
) -> Result<RemoveObserverResponse, LeaderError> {
    let request = RemoveObserverRequest {
        shard: SHARD,
        term,
        follower_name: follower.as_bytes().to_vec(),
        target_shard,
        ..RemoveObserverRequest::default()
    };
    let bytes = request.encode_to_vec();
    lc.remove_observer(&RemoveObserverRequestView::decode_view(&bytes).unwrap())
        .await
}

/// The value of the record at `key` that a read of the leader returns.
async fn read_value(lc: &Lc, key: &str) -> Option<Vec<u8>> {
    let request = ReadRequest {
        gets: vec![GetRequest {
            key: key.as_bytes().to_vec(),
            include_value: true,
            ..GetRequest::default()
        }],
        ..ReadRequest::default()
    };
    let bytes = request.encode_to_vec();
    let value = RefCell::new(None);
    lc.read(
        &ReadRequestView::decode_view(&bytes).unwrap(),
        async |response| {
            *value.borrow_mut() = response.value.clone();
            Ok(())
        },
    )
    .await
    .unwrap();
    value.into_inner()
}

async fn add_follower_with_features(
    lc: &Lc,
    follower: &str,
    (head_term, head_offset): (i64, i64),
    features: Option<&[Feature]>,
) -> Result<(), LeaderError> {
    let request = AddFollowerRequest {
        shard: SHARD,
        term: lc.term(),
        follower_name: follower.as_bytes().to_vec(),
        follower_head_entry_id: EntryId {
            term: head_term,
            offset: head_offset,
            ..EntryId::default()
        }
        .into(),
        follower_features: features
            .map(|features| FollowerFeatures {
                supported: features.iter().map(|f| (*f).into()).collect(),
                ..FollowerFeatures::default()
            })
            .into(),
        ..AddFollowerRequest::default()
    };
    let bytes = request.encode_to_vec();
    lc.add_follower(&AddFollowerRequestView::decode_view(&bytes).unwrap())
        .await
}

/// Makes the followers answer a truncation with the head `(term, offset)`.
fn truncate_to(rpc: &FakeReplicationRpc, term: i64, offset: i64) {
    *rpc.truncate.borrow_mut() = Box::new(move |_, _| {
        let head = EntryId {
            term,
            offset,
            ..EntryId::default()
        };
        Ok(TruncateResponse {
            head_entry_id: head.into(),
            ..TruncateResponse::default()
        })
    });
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    pub(in crate::controller::lead) async fn flush_db(&self) {
        self.db().unwrap().flush().await.unwrap();
    }

    /// The sessions of the term that the shard leads.
    pub(in crate::controller::lead) fn leading_sessions(&self) -> Rc<Sessions> {
        Rc::clone(&self.state.borrow().leading.as_ref().unwrap().sessions)
    }

    /// The value of the record at `key`, or `None` if there is none.
    pub(crate) async fn value_of(&self, key: &[u8]) -> Option<Vec<u8>> {
        let request = GetRequest {
            key: key.to_vec(),
            include_value: true,
            ..GetRequest::default()
        };
        let bytes = request.encode_to_vec();
        let view = GetRequestView::decode_view(&bytes).unwrap();
        let mut response = GetResponse::default();
        self.db()
            .unwrap()
            .get(&view, &mut GetBuf::new(), &mut response)
            .await
            .unwrap();
        (response.status == Status::OK).then(|| response.value.unwrap_or_default())
    }
}

/// A subscription to the notifications of a leader: its task, which dropping
/// cancels, and how it ended, once it did.
struct Subscription {
    _task: JoinHandle<()>,
    ended: Rc<RefCell<Option<Result<(), LeaderError>>>>,
}

impl Subscription {
    fn is_finished(&self) -> bool {
        self.ended.borrow().is_some()
    }

    async fn join(self, env: &Env) -> Result<(), LeaderError> {
        env.eventually(|| self.is_finished()).await;
        self.ended.borrow_mut().take().unwrap()
    }
}

impl Env {
    /// Subscribes to the notifications of `lc` after `start`.
    fn subscribe(
        &self,
        lc: &Rc<Lc>,
        start: Option<i64>,
    ) -> (Subscription, Rc<RefCell<Vec<NotificationBatch>>>) {
        let batches = Rc::new(RefCell::new(Vec::new()));
        let ended = Rc::new(RefCell::new(None));
        let task = self.runtime.spawn({
            let (lc, batches, ended) = (Rc::clone(lc), Rc::clone(&batches), Rc::clone(&ended));
            async move {
                let request = NotificationsRequestView {
                    shard: SHARD,
                    start_offset_exclusive: start,
                    ..NotificationsRequestView::default()
                };
                let result = lc
                    .get_notifications(&request, async |offset, bytes: &[u8]| {
                        let batch = NotificationBatch::decode(&mut &bytes[..]).unwrap();
                        assert_eq!(batch.offset, offset);
                        batches.borrow_mut().push(batch);
                        Ok(())
                    })
                    .await;
                *ended.borrow_mut() = Some(result);
            }
        });
        (Subscription { _task: task, ended }, batches)
    }
}

fn sequential(delta: u64) -> PutRequest {
    PutRequest {
        sequence_key_delta: vec![delta],
        partition_key: Some("x".into()),
        ..put("a", [0])
    }
}

impl Env {
    async fn try_open(&self) -> Result<Rc<Lc>, LeaderError> {
        LeaderController::open(
            &self.kv,
            &self.wal,
            self.runtime.clone(),
            Rc::clone(&self.rpc),
            NAMESPACE,
            SHARD,
            Some(Encoder::Hierarchical),
        )
        .await
    }

    fn cold(&self) -> Env {
        let kv = Factory::new(
            StoreEnv::new(self.fs.clone(), self.runtime.clone()),
            FactoryOptions {
                data_dir: "data".into(),
                cache_size_mb: 1,
                use_wal: false,
                sync_data: false,
            },
        );
        Env {
            kv: Rc::new(kv),
            fs: self.fs.clone(),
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
            rpc: Rc::clone(&self.rpc),
        }
    }

    async fn failing_at<T>(&self, n: u64, call: impl AsyncFnOnce() -> T) -> (T, bool) {
        let ops = self.fs.ops();
        self.fs.fail_at(n);
        let result = call().await;
        self.fs.stop_failing();
        (result, self.fs.ops() - ops >= n)
    }

    async fn corrupt_wal_entry(&self, offset: usize) {
        let path = Path::new("wal/default/shard-1/0.txnx");
        let disk = self.fs.open(path, Access::ReadWrite).await.unwrap();
        let len = disk.len().await.unwrap();
        let (read, buf) = disk.read(ReadBuf::with_len(len as usize), 0, ()).await;
        read.unwrap();
        let codec = Codec::V2;
        let mut position = 0;
        for _ in 0..offset {
            let record = codec.read_record(buf.as_slice(), position).unwrap();
            position += codec.header_size() + record.payload.len() as u32;
        }
        let at = position + codec.header_size();
        let byte = buf.as_slice()[at as usize] ^ 0xff;
        let (written, _) = disk
            .write(WriteBuf::new(vec![byte]), u64::from(at), ())
            .await;
        written.unwrap();
        disk.sync(()).await.unwrap();
    }
}

fn for_each_failing_op(mut test: impl FnMut(u64) -> bool) {
    let mut n = 1;
    while test(n) {
        n += 1;
    }
}

fn trimmed_wal_options() -> wal::FactoryOptions {
    wal::FactoryOptions {
        base_dir: "wal".into(),
        log: wal::Options {
            segment_size: 4 * 1024,
            sync_data: true,
        },
        trimmer: wal::TrimmerOptions {
            retention: Duration::from_secs(3600),
            check_interval: Duration::from_secs(60),
        },
    }
}

fn assert_released(lc: &Lc) {
    assert_eq!(lc.status(), ServingStatus::FENCED);
    let state = lc.state.borrow();
    assert!(state.leading.is_none());
    assert!(state.followers.is_empty());
    assert!(state.observers.is_empty());
}

fn assert_proposal_error(err: &LeaderError) {
    assert!(
        matches!(err, LeaderError::NotLeader | LeaderError::NotApplied { .. }),
        "{err}"
    );
}

fn quorum_commit_offset(lc: &Lc) -> i64 {
    lc.state
        .borrow()
        .leading
        .as_ref()
        .unwrap()
        .tracker
        .commit_offset()
}

struct Failing(&'static str);

impl Failing {
    fn enable(name: &'static str) -> Self {
        failpoint::enable(name, io::ErrorKind::UnexpectedEof);
        Failing(name)
    }
}

impl Drop for Failing {
    fn drop(&mut self) {
        failpoint::disable(self.0);
    }
}
