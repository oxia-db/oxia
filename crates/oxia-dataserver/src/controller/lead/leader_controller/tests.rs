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
use oxia_proto::io::oxia::proto::v1::{GetRequest, GetResponse, KeyComparisonType, Status};
use oxia_proto::proto::__buffa::oneof::{control_request, log_entry_value};
use oxia_proto::replication::{
    BecomeLeaderRequest, NewTermOptions, NewTermRequest, NewTermRequestView,
};
use oxia_runtime::Simulation;
use roble::sim::SimFs;

use super::*;
use crate::controller::statemachine::tests::{control_entry, write_entry};
use crate::db::NoOpCallback;
use crate::db::kvstore::GetBuf;
use crate::db::kvstore::{Factory, FactoryOptions, StoreEnv};
use crate::db::tests::{Logs, feature_enable, put, puts};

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

        // The controller is still usable for a term with supported features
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
fn test_leader_controller_become_leader_commits_earlier_terms_with_an_entry_of_its_term() {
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
            assert_eq!(
                get(&*lc.db().unwrap(), key).await.status,
                Status::OK,
                "{key}"
            );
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
        // Each key holds the version of its only put: applied again, the
        // first two would take new versions, and push the others' along
        for (offset, key) in ["key-0", "key-1", "key-2", "key-3"].into_iter().enumerate() {
            let found = get(&*lc.db().unwrap(), key).await;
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
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_rejects_replication() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let err = become_leader(&lc, 1, 3, &[]).await.unwrap_err();
        assert!(
            matches!(
                err,
                LeaderError::Replication {
                    replication_factor: 3
                }
            ),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "the replication to followers is not supported yet: replication factor 3"
        );

        let request = BecomeLeaderRequest {
            shard: SHARD,
            term: 1,
            replication_factor: 1,
            follower_maps: [("follower".to_owned(), EntryId::default())]
                .into_iter()
                .collect(),
            ..BecomeLeaderRequest::default()
        };
        let err = become_leader_with(&lc, &request).await.unwrap_err();
        assert!(matches!(err, LeaderError::Replication { .. }), "{err}");
        assert_eq!(lc.status(), ServingStatus::FENCED);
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
            let found = get(&*lc.db().unwrap(), key).await;
            assert_eq!(found.status, Status::OK, "{key}");
            assert_eq!(found.value.as_deref(), Some(key.as_bytes()));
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
        // The log of a follower that has yet to apply any entry
        for (offset, request) in [
            sequential_put(&[1, 1]),
            // Fewer deltas than the parts of the sequence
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
        assert_eq!(get(&*lc.db().unwrap(), "b").await.status, Status::OK);

        let err = lc.write(sequential_put(&[1])).await.unwrap_err();
        assert!(
            matches!(err, LeaderError::Db(DbError::WriteRejected(_))),
            "{err}"
        );
        // After the 3 entries, the entry of term 2, then the rejected write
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
        assert_eq!(
            get(&*lc.db().unwrap(), "large").await.status,
            Status::KEY_NOT_FOUND
        );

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
        let lc = Rc::new(env.open().await);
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
        Rc::into_inner(lc).unwrap().close().await.unwrap();
    });
}

/// An entry that fails to apply fails, and the term applies no entry after it:
/// the next leader applies them, from the log.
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
            let (failed, failure) = oneshot::channel();
            let (next, next_failure) = oneshot::channel();
            lc.propose(value.clone(), Some(failed)).await.unwrap();
            let request = LogEntryValue {
                value: WriteRequests {
                    writes: vec![puts(vec![put("a", "0")])],
                    ..WriteRequests::default()
                }
                .into(),
                ..LogEntryValue::default()
            };
            lc.propose(request.encode_to_vec(), Some(next))
                .await
                .unwrap();
            lc.sync().await.unwrap();

            let err = failure.await.unwrap().unwrap_err();
            assert!(
                matches!(err, LeaderError::Db(_) | LeaderError::Apply(_)),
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
            let err = write(&lc, "b").await.unwrap_err();
            assert!(
                matches!(err, LeaderError::NotApplied { offset: 2 }),
                "{err}"
            );
            assert_eq!(lc.applied_offset.get(), INVALID_OFFSET);
            lc.close().await.unwrap();
        });
    }
}

#[test]
fn test_leader_controller_logs_a_failed_apply() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let lc = env.open().await;
            new_term(&lc, 1).await.unwrap();
            become_leader(&lc, 1, 1, &[]).await.unwrap();
            let (failed, failure) = oneshot::channel();
            lc.propose(LogEntryValue::default().encode_to_vec(), Some(failed))
                .await
                .unwrap();
            lc.sync().await.unwrap();
            failure.await.unwrap().unwrap_err();
            lc.close().await.unwrap();
        });
    });
    assert!(
        logs.iter().any(|line| line
            == "ERROR oxia_dataserver::controller::lead::leader_controller::applier: Failed to \
                apply a committed entry: the term applies no other entry namespace=\"default\" \
                shard=1 offset=0 error=unknown proposal type"),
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
        Rc::into_inner(db).unwrap().close().await.unwrap();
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
            lc.close().await.unwrap();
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
            "INFO oxia_dataserver::controller::lead::leader_controller: Closed leader controller \
             namespace=\"default\" shard=1",
        ]
    );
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

struct Env {
    kv: Factory<SimFs>,
    wal: wal::Factory<SimFs>,
    runtime: Runtime,
}

impl Env {
    async fn open(&self) -> LeaderController<SimFs> {
        LeaderController::open(
            &self.kv,
            &self.wal,
            self.runtime.clone(),
            NAMESPACE,
            SHARD,
            Some(Encoder::Hierarchical),
        )
        .await
        .unwrap()
    }

    async fn open_db(&self) -> Db<SimFs> {
        Db::open(&self.kv, NAMESPACE, SHARD, Some(Encoder::Hierarchical))
            .await
            .unwrap()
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

fn simulate<T>(test: impl AsyncFnOnce(Env) -> T) -> T {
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
        fs,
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
    simulation.block_on(test(Env { kv, wal, runtime }))
}

async fn new_term(lc: &LeaderController<SimFs>, term: i64) -> Result<NewTermResponse, LeaderError> {
    let request = NewTermRequest {
        shard: SHARD,
        term,
        ..NewTermRequest::default()
    };
    new_term_with(lc, &request).await
}

async fn new_term_with(
    lc: &LeaderController<SimFs>,
    request: &NewTermRequest,
) -> Result<NewTermResponse, LeaderError> {
    let bytes = request.encode_to_vec();
    lc.new_term(&NewTermRequestView::decode_view(&bytes).unwrap())
        .await
}

async fn become_leader(
    lc: &LeaderController<SimFs>,
    term: i64,
    replication_factor: u32,
    features: &[Feature],
) -> Result<(), LeaderError> {
    let request = BecomeLeaderRequest {
        shard: SHARD,
        term,
        replication_factor,
        features_supported: features.iter().map(|f| (*f).into()).collect(),
        ..BecomeLeaderRequest::default()
    };
    become_leader_with(lc, &request).await
}

async fn become_leader_with(
    lc: &LeaderController<SimFs>,
    request: &BecomeLeaderRequest,
) -> Result<(), LeaderError> {
    let bytes = request.encode_to_vec();
    lc.become_leader(&BecomeLeaderRequestView::decode_view(&bytes).unwrap())
        .await
}

fn head(response: &NewTermResponse) -> (i64, i64) {
    (response.head_entry_id.term, response.head_entry_id.offset)
}

fn next_offset(lc: &LeaderController<SimFs>) -> i64 {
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
    let bytes = request.encode_to_vec();
    let view = oxia_proto::io::oxia::proto::v1::GetRequestView::decode_view(&bytes).unwrap();
    let mut response = GetResponse::default();
    db.get(&view, &mut GetBuf::new(), &mut response)
        .await
        .unwrap();
    response
}

fn capture_logs(run: impl FnOnce()) -> Vec<String> {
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

async fn write(lc: &LeaderController<SimFs>, key: &str) -> Result<WriteResponse, LeaderError> {
    lc.write(puts(vec![put(key, key)])).await
}

async fn entries(lc: &LeaderController<SimFs>) -> Vec<LogEntry> {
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
