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

use crate::log::tests::entry_at;
use crate::state::ShardState;
use crate::{Leadership, NewTermConfig, Role, ShardControl, ShardWriter};
use oxia_async::CancellationToken;
use oxia_proto::io::oxia::proto::v1::Status;

use oxia_db::tests::{
    commit_offset, control_entry, feature_enable, get_value, put, put_raw, puts, write_entry,
};

use crate::state::leader::session::tests::{close_session, create_session};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::PutRequest;

use super::fixtures::{NAMESPACE, for_each_failing_op, simulate};
use super::requests::{
    become_leader, become_leader_request, become_leader_with, capture_logs, get, give_up_on, head,
    new_term, read_all, read_value, write,
};
use crate::error::ShardError;
use crate::state::leader::quorum::NO_OP_VALUE;
use crate::tests::files::close_files;
use buffa::{EnumValue, MessageView};
use oxia_db::{Database, DatabaseReader, DbError, INVALID_OFFSET, INVALID_TERM};
use oxia_proto::replication::{Feature, LogEntryView};

#[compio::test]
async fn test_leader_controller_not_initialized() {
    simulate(async |env| {
        let lc = env.open().await;
        assert_eq!(lc.term().await, INVALID_TERM);
        assert_eq!(lc.settled_role().await, Role::NotMember);
        let err = write(&lc, "a").await.unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        assert_eq!(err.to_string(), "oxia: node is not leader");
        let err = read_all(&lc, vec![get_value("a")]).await.unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_become_leader_no_fencing() {
    simulate(async |env| {
        let lc = env.open().await;
        let err = become_leader(&lc, 1, 1, &[]).await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::RoleInvalid {
                    role: Role::NotMember
                }
            ),
            "{err}"
        );
        assert_eq!(err.to_string(), "oxia: invalid status");
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_become_leader_rf1() {
    simulate(async |env| {
        let lc = env.open().await;
        let response = new_term(&lc, 1).await.unwrap();
        assert_eq!(head(&response), (INVALID_TERM, INVALID_OFFSET));
        assert_eq!(response.commit_offset, INVALID_OFFSET);
        assert_eq!(lc.settled_role().await, Role::Fenced);

        become_leader(&lc, 1, 1, &[]).await.unwrap();
        assert_eq!(lc.settled_role().await, Role::Leader);
        assert_eq!(lc.term().await, 1);
        assert_eq!(lc.log().await.last_offset(), INVALID_OFFSET);
        assert_eq!(lc.log().await.next_offset(), 0);

        let response = lc
            .write_and_wait(puts(vec![put("a", "value-a")]))
            .await
            .unwrap();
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
        assert_eq!(lc.applied_offset().await, 0);

        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 0));
        assert_eq!(lc.term().await, 2);
        assert_eq!(lc.settled_role().await, Role::Fenced);
        let err = write(&lc, "a").await.unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        let err = read_all(&lc, vec![get_value("a")]).await.unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_term_persistent() {
    simulate(async |env| {
        let lc = env.open().await;
        let response = new_term(&lc, 5).await.unwrap();
        assert_eq!(head(&response), (INVALID_TERM, INVALID_OFFSET));
        assert_eq!(lc.term().await, 5);
        assert_eq!(lc.settled_role().await, Role::Fenced);
        lc.close().await.unwrap();

        let lc = env.open().await;
        assert_eq!(lc.term().await, 5);
        assert_eq!(lc.settled_role().await, Role::Fenced);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_fence_term() {
    simulate(async |env| {
        env.update_term(5).await;
        let lc = env.open().await;
        assert_eq!(lc.term().await, 5);
        assert_eq!(lc.settled_role().await, Role::Fenced);

        let err = new_term(&lc, 4).await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::TermInvalid {
                    term: 4,
                    current: 5
                }
            ),
            "{err}"
        );
        assert_eq!(err.to_string(), "oxia: invalid term");
        assert_eq!(lc.settled_role().await, Role::Fenced);

        let response = new_term(&lc, 5).await.unwrap();
        assert_eq!(head(&response), (INVALID_TERM, INVALID_OFFSET));
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_become_leader_term() {
    simulate(async |env| {
        env.update_term(5).await;
        let lc = env.open().await;
        for term in [4, 6] {
            let err = become_leader(&lc, term, 1, &[]).await.unwrap_err();
            assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
        }
        become_leader(&lc, 5, 1, &[]).await.unwrap();
        assert_eq!(lc.settled_role().await, Role::Leader);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_new_term_rejects_the_term_it_leads() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();

        let err = new_term(&lc, 1).await.unwrap_err();
        assert!(
            matches!(err, ShardError::RoleInvalid { role: Role::Leader }),
            "{err}"
        );
        assert_eq!(lc.settled_role().await, Role::Leader);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_new_term_rejects_unsupported_feature() {
    simulate(async |env| {
        let lc = env.open().await;
        let config = NewTermConfig {
            features: vec![EnumValue::from(999)],
            ..NewTermConfig::default()
        };
        let err = lc.new_term(NAMESPACE, Some(1), Some(config)).await.unwrap_err();
        assert!(
            matches!(&err, ShardError::TermFeaturesUnsupported { term: 1, features } if *features == [EnumValue::from(999)]),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "term 1 pins features [Unknown(999)] not supported by this binary: oxia: unsupported \
             features"
        );
        assert_eq!(lc.term().await, INVALID_TERM);
        assert_eq!(lc.settled_role().await, Role::NotMember);

        let config = NewTermConfig {
            notifications_enabled: true,
            features: vec![Feature::FEATURE_DB_CHECKSUM.into()],
            ..NewTermConfig::default()
        };
        let response = lc.new_term(NAMESPACE, Some(1), Some(config)).await.unwrap();
        assert!(response.features_enabled.is_empty());
        assert_eq!(lc.settled_role().await, Role::Fenced);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_new_term_records_its_config() {
    simulate(async |env| {
        let lc = env.open().await;
        let config = NewTermConfig {
            notifications_enabled: false,
            features: vec![EnumValue::from(Feature::FEATURE_DB_CHECKSUM)],
            ..NewTermConfig::default()
        };
        lc.new_term(NAMESPACE, Some(1), Some(config)).await.unwrap();
        let term = lc.db().await.unwrap().term();
        assert_eq!(term.number, 1);
        assert!(!term.config.notifications_enabled);
        assert_eq!(
            term.config.features,
            [EnumValue::from(Feature::FEATURE_DB_CHECKSUM)]
        );
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_become_leader_rejects_missing_enabled_feature() {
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
            matches!(&err, ShardError::EnsembleFeaturesMissing { term: 1, features } if *features == [EnumValue::from(feature)]),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "cannot lead term 1: features [FEATURE_DB_CHECKSUM] are enabled in the database \
             but not supported by the whole ensemble: oxia: unsupported features"
        );
        assert_eq!(lc.settled_role().await, Role::Fenced);

        become_leader(&lc, 1, 1, &[feature]).await.unwrap();
        assert_eq!(lc.settled_role().await, Role::Leader);
        lc.close().await.unwrap();
    })
    .await;
}

/// The entries that the log holds past the database's commit offset are
/// committed by an entry of the new term, then applied, before the leader
/// serves.
#[compio::test]
async fn test_leader_controller_become_leader_commits_earlier_terms_without_followers() {
    simulate(async |env| {
        env.append_writes(0..3).await;
        let lc = env.open().await;
        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 2));
        assert_eq!(response.commit_offset, INVALID_OFFSET);

        become_leader(&lc, 2, 1, &[]).await.unwrap();
        assert_eq!(lc.log().await.last_offset(), 3);
        let wal = lc.wal().await;
        let read = entry_at(&wal, 3).await;
        let entry = LogEntryView::decode_view(&read).unwrap();
        assert_eq!((entry.term, entry.offset, entry.value), (2, 3, NO_OP_VALUE));

        assert_eq!(commit_offset(&lc.db().await.unwrap()).await, 3);
        assert_eq!(lc.applied_offset().await, 3);
        assert_eq!(lc.log().await.next_offset(), 4);
        for key in ["key-0", "key-1", "key-2"] {
            let results = read_all(&lc, vec![get_value(key)]).await.unwrap();
            assert_eq!(results.len(), 1);
            assert_eq!(results[0].status, Status::OK, "{key}");
            assert_eq!(results[0].value.as_deref(), Some(&b"v"[..]));
        }

        let response = new_term(&lc, 3).await.unwrap();
        assert_eq!(head(&response), (2, 3));
        assert_eq!(response.commit_offset, 3);
        lc.close().await.unwrap();
    })
    .await;
}

/// A database that holds a prefix of the log gets only the entries after its
/// commit offset: those it holds aren't applied again.
#[compio::test]
async fn test_leader_controller_become_leader_applies_after_the_database_commit_offset() {
    simulate(async |env| {
        env.append_writes(0..4).await;
        for offset in 0..2 {
            let request = puts(vec![put(format!("key-{offset}"), "v")]);
            env.apply(&write_entry(offset, request)).await;
        }
        let lc = env.open().await;
        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 3));
        assert_eq!(response.commit_offset, 1);

        become_leader(&lc, 2, 1, &[]).await.unwrap();
        assert_eq!(commit_offset(&lc.db().await.unwrap()).await, 4);
        for (offset, key) in ["key-0", "key-1", "key-2", "key-3"].into_iter().enumerate() {
            let found = get(&lc.db().await.unwrap(), key).await;
            let version = found.version.as_option().unwrap();
            assert_eq!(version.version_id, offset as i64, "{key}");
            assert_eq!(version.modifications_count, 0, "{key}");
        }
        lc.close().await.unwrap();
    })
    .await;
}

/// A leader whose log is committed has no entry to append for its term.
#[compio::test]
async fn test_leader_controller_become_leader_with_a_committed_wal() {
    simulate(async |env| {
        env.append_writes(0..3).await;
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        lc.close().await.unwrap();

        let lc = env.open().await;
        new_term(&lc, 3).await.unwrap();
        become_leader(&lc, 3, 1, &[]).await.unwrap();
        assert_eq!(lc.log().await.last_offset(), 3);
        assert_eq!(lc.log().await.next_offset(), 4);
        lc.close().await.unwrap();
    })
    .await;
}

/// A leader seeded from a snapshot has an empty log, and a database at the
/// offset of the snapshot: its entries continue after it.
#[compio::test]
async fn test_leader_controller_become_leader_with_empty_wal_after_snapshot() {
    simulate(async |env| {
        env.apply(&write_entry(9, puts(vec![put("a", "0")]))).await;
        let lc = env.open().await;
        let response = new_term(&lc, 1).await.unwrap();
        assert_eq!(head(&response), (INVALID_TERM, 9));
        assert_eq!(response.commit_offset, 9);

        become_leader(&lc, 1, 1, &[]).await.unwrap();
        assert_eq!(lc.log().await.last_offset(), INVALID_OFFSET);
        assert_eq!(lc.log().await.next_offset(), 10);
        assert_eq!(create_session(&lc, 5_000).await.unwrap(), 10);
        assert_eq!(commit_offset(&lc.db().await.unwrap()).await, 10);

        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 10));
        assert_eq!(response.commit_offset, 10, "the entry of the term it led");
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_become_leader_fails_when_the_wal_entries_cant_be_applied() {
    simulate(async |env| {
        let mut entry = write_entry(0, puts(vec![put("a", "0")]));
        entry.value = vec![0xff];
        env.append(&entry).await;
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();

        let err = become_leader(&lc, 2, 1, &[]).await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::DatabaseFailed(DbError::InvalidEntry { offset: 0, .. })
            ),
            "{err}"
        );
        assert_eq!(lc.settled_role().await, Role::Fenced);
        lc.close().await.unwrap();
    })
    .await;
}

/// A member whose last entry doesn't decode can't tell where its log ends: it takes the term, and
/// fails to lead it. It stays fenced. Not in the Go tests.
#[compio::test]
async fn test_leader_controller_become_leader_fails_when_the_last_entry_does_not_decode() {
    simulate(async |env| {
        let wal = env.open_wal(NAMESPACE).await;
        wal.append(0, &[0xff]).await.unwrap();
        wal.close().await.unwrap();

        let lc = env.open().await;
        let err = new_term(&lc, 1).await.unwrap_err();
        let failed = "get head entry failed: ";
        assert!(err.to_string().starts_with(failed), "{err}");
        assert_eq!(
            (lc.settled_role().await, lc.term().await),
            (Role::Fenced, 1)
        );
        let err = become_leader(&lc, 1, 1, &[]).await.unwrap_err();
        assert!(
            matches!(err, ShardError::EntryInvalid { offset: 0, .. }),
            "{err}"
        );
        assert_eq!(
            (lc.settled_role().await, lc.term().await),
            (Role::Fenced, 1)
        );
        lc.close().await.unwrap();
    })
    .await;
}

/// A session whose record doesn't decode fails the leader, which stays
/// fenced.
#[compio::test]
async fn test_leader_controller_become_leader_fails_on_a_session_that_does_not_decode() {
    simulate(async |env| {
        let db = env.open_db().await;
        put_raw(&db, b"__oxia/session/0000000000000001", &[0xff]).await;
        db.close().await.unwrap();
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();

        let err = become_leader(&lc, 1, 1, &[]).await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::DatabaseFailed(DbError::CorruptedRecord { .. })
            ),
            "{err}"
        );
        assert_eq!(lc.settled_role().await, Role::Fenced);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_become_leader_fails_when_canceled_before_the_wal_is_committed() {
    simulate(async |env| {
        env.append_writes(0..1).await;
        env.replication_provider.manual_acks.set(true);
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        let leadership = become_leader_request(2, 2, &[("f1", INVALID_TERM, INVALID_OFFSET)]);
        give_up_on(become_leader_with(&lc, &leadership)).await;
        assert_eq!(lc.settled_role().await, Role::Fenced);
        assert_eq!(env.replication_provider.open.get(), 0);
        lc.close().await.unwrap();
    })
    .await;
}

/// The election stops too while it waits for a follower that never truncates its log. Not in the
/// Go tests.
#[compio::test]
async fn test_leader_controller_become_leader_fails_when_canceled_before_a_follower_truncates_its_log()
 {
    simulate(async |env| {
        env.append_writes(0..2).await;
        env.replication_provider.block_truncate.set(true);
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        let leadership = become_leader_request(2, 2, &[("f1", 0, 3)]);
        give_up_on(become_leader_with(&lc, &leadership)).await;
        assert_eq!(env.replication_provider.truncates.borrow().len(), 1);
        assert_eq!(lc.settled_role().await, Role::Fenced);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_new_term_waits_for_pending_syncs() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        new_term(&lc, 2).await.unwrap();
        // No other member holds the next entry: it isn't committed
        become_leader(&lc, 2, 2, &[]).await.unwrap();
        let log = lc.log().await;
        let proposed = lc.write(puts(vec![put("b", "b")])).await.unwrap();
        assert_eq!(log.last_offset(), 0);

        let response = new_term(&lc, 3).await.unwrap();
        assert_eq!(head(&response), (2, 1));
        let err = proposed.await.unwrap_err();
        assert!(
            matches!(err, ShardError::EntryNotApplied { offset: 1 }),
            "{err}"
        );

        become_leader(&lc, 3, 1, &[]).await.unwrap();
        write(&lc, "c").await.unwrap();
        for key in ["a", "b", "c"] {
            assert_eq!(read_value(&lc, key).await, Some(key.as_bytes().to_vec()));
        }
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_new_term_fails_when_the_term_cant_be_stored() {
    let mut not_stored = 0;
    for_each_failing_op(async |n| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            let (fenced, failed) = env.failing_at(n, async || new_term(&lc, 2).await).await;
            if fenced.is_err() && lc.term().await == 1 {
                not_stored += 1;
                // It doesn't lead the term before any more
                assert_eq!(lc.settled_role().await, Role::Fenced);
            }
            let _ = lc.close().await;
            failed
        })
        .await
    })
    .await;
    assert!(not_stored > 0);
}

/// A batch of deletes of the ephemeral records whose session is gone that
/// doesn't fit in an entry fails: the leader logs it, and leads all the same.
/// With the natural key sorting, the end of a session leaves its records.
#[compio::test]
async fn test_leader_controller_logs_a_failed_delete_of_orphaned_ephemerals() {
    let logs = capture_logs(async {
        simulate(async |env| {
            let env = env.with_segment_size(64 * 1024);
            let lc = env.leader_with(Encoder::Natural, &[]).await;
            let session = create_session(&lc, 60_000).await.unwrap();
            for batch in 0..11 {
                let records = (0..100)
                    .map(|i| PutRequest {
                        session_id: Some(session),
                        ..put(format!("{:0100}", batch * 100 + i), "")
                    })
                    .collect();
                lc.write_and_wait(puts(records)).await.unwrap();
            }
            close_session(&lc, session).await.unwrap();
            lc.close().await.unwrap();
            let lc = env.open_with(Encoder::Natural).await;
            new_term(&lc, 2).await.unwrap();
            become_leader(&lc, 2, 1, &[]).await.unwrap();
            lc.close().await.unwrap();
        })
        .await;
    })
    .await;
    assert!(
        logs.iter().any(|line| line
            .contains("Failed to delete the ephemeral records of sessions that are gone")),
        "{logs:#?}"
    );
}

/// A member that fails to become the leader once its log is committed ends all that it
/// started: the shard is fenced in its term, and knows what its leaders told it. Not in the
/// Go tests.
#[compio::test]
async fn test_leader_controller_become_leader_fails_when_the_features_cant_be_enabled() {
    simulate(async |env| {
        let (shard, (log, db, mut commit)) = env.open_files().await;
        commit.hear(5);
        let wal = log.wal().clone();
        let (state, fenced) = ShardState::new(&shard, (log, db, commit))
            .new_term(&shard, Some(1), None)
            .await;
        assert_eq!(fenced.unwrap().commit_offset, 5);
        let state = state.unwrap();
        wal.close().await.unwrap();

        let features = [Feature::FEATURE_DB_CHECKSUM];
        let leadership = Leadership {
            features_supported: features.map(EnumValue::from).to_vec(),
            ..become_leader_request(1, 1, &[])
        };
        let (state, led) = state
            .become_leader(&shard, &CancellationToken::new(), &leadership)
            .await;
        let err = led.unwrap_err();
        assert!(matches!(err, ShardError::LogFailed(_)), "{err}");
        let state = state.unwrap();
        let term = state.term();
        assert_eq!((shard.role(), term), (Role::Fenced, 1));
        let (state, fenced) = state.new_term(&shard, Some(2), None).await;
        assert_eq!(fenced.unwrap().commit_offset, 5);
        let (log, db, _) = state.unwrap().stop().await;
        let _ = close_files(log, db).await;
    })
    .await;
}
