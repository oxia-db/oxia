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
use oxia_common::rpc::grpc::Status as GrpcStatus;
use oxia_proto::io::oxia::proto::v1::{
    CreateSessionRequest, DeleteRangeRequest, DeleteRequest, GetRequest, GetRequestView,
    GetResponse, KeyComparisonType, PutRequest, ReadRequest, SecondaryIndex, Status,
};
use oxia_proto::proto::__buffa::oneof::{control_request, log_entry_value};
use oxia_proto::proto::StorageEntry;
use oxia_proto::replication::{
    BecomeLeaderRequest, DeleteShardRequest, NewTermOptions, NewTermRequest,
};
use oxia_runtime::Simulation;
use roble::sim::SimFs;
use std::time::Duration;

use super::*;
use crate::controller::lead::tests::shadow_of;
use crate::controller::statemachine::tests::{control_entry, write_entry};
use crate::db::kvstore::GetBuf;
use crate::db::kvstore::{Factory, FactoryOptions, StoreEnv};
use crate::db::tests::{Logs, feature_enable, get_value, put, put_raw, puts};
use crate::db::{NoOpCallback, Rejection};

const NAMESPACE: &str = "default";
const SHARD: i64 = 1;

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

/// A term with followers waits for the follower cursors, which come with a
/// later change. Not in the Go tests.
#[test]
fn test_leader_controller_become_leader_rejects_followers() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let err = become_leader(&lc, 1, 2, &[]).await.unwrap_err();
        assert!(
            matches!(
                err,
                LeaderError::Replication {
                    replication_factor: 2
                }
            ),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "the replication to followers is not supported yet: replication factor 2"
        );
        let mut request = become_leader_request(1, 1);
        request
            .follower_maps
            .insert("f1".to_owned(), EntryId::default());
        let err = become_leader_with(&lc, &request).await.unwrap_err();
        assert!(matches!(err, LeaderError::Replication { .. }), "{err}");
        assert_eq!(lc.status(), ServingStatus::FENCED);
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

/// A committed entry that fails to apply ends the applies of the term: the
/// entries after it, and the writes proposed later, fail, and the next leader
/// applies them from the log. Not in the Go tests, whose leader retries the
/// entry, which comes with a later change.
#[test]
fn test_leader_controller_failed_apply_ends_the_term_applies() {
    for value in [
        LogEntryValue {
            value: feature_enable_values(&[EnumValue::from(999)]).into(),
            ..LogEntryValue::default()
        }
        .encode_to_vec(),
        LogEntryValue::default().encode_to_vec(),
        vec![0xff],
    ] {
        let logs = capture_logs(|| {
            simulate(async |env| {
                let lc = env.open().await;
                new_term(&lc, 1).await.unwrap();
                become_leader(&lc, 1, 1, &[]).await.unwrap();
                let (failed, failure) = oneshot::channel();
                let (next, next_failure) = oneshot::channel();
                lc.propose(|_| value.clone(), Some(failed)).await.unwrap();
                let request = write_entry_value(puts(vec![put("a", "0")]));
                lc.propose(|_| request, Some(next)).await.unwrap();
                lc.sync().await.unwrap();

                let err = failure.await.unwrap().unwrap_err();
                assert!(
                    matches!(err, LeaderError::Apply(_) | LeaderError::Db(_)),
                    "{err}"
                );
                let err = next_failure.await.unwrap().unwrap_err();
                assert!(
                    matches!(err, LeaderError::NotApplied { offset: 1 }),
                    "{err}"
                );
                assert_eq!(
                    err.to_string(),
                    "oxia: the term ended before applying the entry 1: oxia: resource \
                     unavailable"
                );
                let err = write(&lc, "b").await.unwrap_err();
                assert!(
                    matches!(err, LeaderError::NotApplied { offset: 2 }),
                    "{err}"
                );
                assert_eq!(lc.applied_offset.get(), INVALID_OFFSET);

                new_term(&lc, 2).await.unwrap();
                lc.close().await.unwrap();
            });
        });
        assert!(
            logs.iter().any(|line| line.starts_with(
                "ERROR oxia_dataserver::controller::lead::leader_controller: Failed to apply a \
                 committed entry: the term applies no other entry namespace=\"default\" shard=1 \
                 offset=0 error="
            )),
            "{logs:#?}"
        );
    }
}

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
/// again starts from nothing. Not in the Go tests.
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
/// Not in the Go tests.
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
    let status = GrpcStatus::from(LeaderError::Replication {
        replication_factor: 2,
    });
    assert_eq!(status.code(), Code::Unknown);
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

pub(crate) type Lc = LeaderController<SimFs>;

pub(crate) struct Env {
    kv: Rc<Factory<SimFs>>,
    pub(crate) fs: SimFs,
    wal: wal::Factory<SimFs>,
    pub(crate) runtime: Runtime,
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
            NAMESPACE,
            SHARD,
            Some(key_sorting),
        )
        .await
        .unwrap()
    }

    async fn leader(&self, term: i64) -> Rc<Lc> {
        let lc = self.open().await;
        new_term(&lc, term).await.unwrap();
        become_leader(&lc, term, 1, &[]).await.unwrap();
        lc
    }

    pub(crate) async fn open_db(&self) -> Db<SimFs> {
        Db::open(&self.kv, NAMESPACE, SHARD, Some(Encoder::Hierarchical))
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

struct NoProvider;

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

fn become_leader_request(term: i64, replication_factor: u32) -> BecomeLeaderRequest {
    BecomeLeaderRequest {
        shard: SHARD,
        term,
        replication_factor,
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
        ..become_leader_request(term, replication_factor)
    };
    become_leader_with(lc, &request).await
}

async fn become_leader_with(lc: &Lc, request: &BecomeLeaderRequest) -> Result<(), LeaderError> {
    let bytes = request.encode_to_vec();
    lc.become_leader(&BecomeLeaderRequestView::decode_view(&bytes).unwrap())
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

async fn get(db: &Db<SimFs>, key: &str) -> GetResponse {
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
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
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

async fn read_all(lc: &Lc, gets: Vec<GetRequest>) -> Result<Vec<GetResponse>, LeaderError> {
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

impl<F: Fs + 'static> LeaderController<F> {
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

    pub(crate) fn is_feature_enabled(&self, feature: Feature) -> bool {
        self.db().unwrap().features().contains(feature)
    }
}
