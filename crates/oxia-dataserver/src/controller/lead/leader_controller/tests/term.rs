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

//! The tests of the changes of term and of role.

use buffa::Message;
use oxia_proto::io::oxia::proto::v1::{CreateSessionRequest, Status};
use oxia_proto::proto::StorageEntry;
use oxia_proto::replication::{NewTermOptions, NewTermRequest};
use std::future::ready;

use crate::controller::lead::tests::shadow_of;
use crate::controller::statemachine::tests::{control_entry, write_entry};
use crate::db::tests::{feature_enable, get_value, put, put_raw, puts};

use super::fixtures::{Lc, NAMESPACE, SHARD, for_each_failing_op, simulate};
use super::requests::{
    become_leader, become_leader_request, capture_logs, get, head, new_term, new_term_with,
    read_all, read_value, write,
};
use crate::controller::lead::leader_controller::error::LeaderError;
use crate::controller::lead::leader_controller::leader_controller::NO_OP_VALUE;
use crate::controller::lead::leader_controller::log::write_entry_value;
use crate::controller::statemachine::StateMachineError;
use crate::db::{Db, DbError, INVALID_TERM};
use crate::wal::INVALID_OFFSET;
use buffa::{EnumValue, MessageView};
use oxia_common::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::CreateSessionRequestView;
use oxia_proto::replication::{BecomeLeaderRequestView, Feature, LogEntryView, ServingStatus};
use tokio::sync::oneshot;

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

fn next_offset(lc: &Lc) -> i64 {
    lc.state
        .borrow()
        .leading
        .as_ref()
        .unwrap()
        .tracker
        .peek_next_offset()
}
