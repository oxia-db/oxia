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

//! The tests of the status of the shard, its features, its logs and its freeze.

use oxia_proto::io::oxia::proto::v1::Status;
use oxia_proto::replication::{NewTermOptions, NewTermRequest};

use crate::controller::statemachine::tests::control_entry;
use crate::db::tests::{feature_enable, put, puts};

use super::fixtures::{NAMESPACE, SHARD, simulate};
use super::requests::{
    become_leader, capture_logs, delete_shard, freeze, new_term, new_term_with,
    new_term_with_features, read_value, write,
};
use crate::controller::lead::leader_controller::error::LeaderError;
use crate::controller::lead::quorum_ack_tracker::QuorumAckError;
use crate::db::DbError;
use crate::wal::INVALID_OFFSET;
use buffa::EnumValue;
use oxia_proto::replication::{DeleteShardRequestView, Feature, ServingStatus};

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
            "INFO oxia_dataserver::controller::lead::leader_controller::leader_controller: Created leader controller \
             namespace=\"default\" shard=1 term=-1",
            "WARN oxia_dataserver::controller::lead::leader_controller::term: Rejecting new term: it \
             pins features not supported by this binary namespace=\"default\" shard=1 term=1 \
             unsupported=[Unknown(999)]",
            "INFO oxia_dataserver::controller::lead::leader_controller::term: Leader successfully \
             initialized in new term namespace=\"default\" shard=1 term=1 head_term=-1 \
             head_offset=0 commit_offset=0",
            "WARN oxia_dataserver::controller::lead::leader_controller::term: Refusing to lead: the \
             ensemble does not support features already enabled on the shard \
             namespace=\"default\" shard=1 term=1 missing=[FEATURE_DB_CHECKSUM]",
            "INFO oxia_dataserver::controller::lead::leader_controller::term: Started leading the shard \
             namespace=\"default\" shard=1 term=1",
            "WARN oxia_dataserver::controller::lead::leader_controller::close: Invalid term when \
             deleting shard namespace=\"default\" shard=1 term=1 new_term=0",
            "INFO oxia_dataserver::controller::lead::leader_controller::close: Closed leader controller \
             namespace=\"default\" shard=1",
            "INFO oxia_dataserver::controller::lead::leader_controller::leader_controller: Created leader controller \
             namespace=\"default\" shard=1 term=1",
            "INFO oxia_dataserver::controller::lead::leader_controller::term: Leader successfully \
             initialized in new term namespace=\"default\" shard=1 term=2 head_term=-1 \
             head_offset=0 commit_offset=0",
            "INFO oxia_dataserver::controller::lead::leader_controller::term: Started leading the shard \
             namespace=\"default\" shard=1 term=2",
            "INFO oxia_dataserver::controller::lead::leader_controller::close: Deleting shard \
             namespace=\"default\" shard=1 term=2",
            "INFO oxia_dataserver::controller::lead::leader_controller::close: Closed leader controller \
             namespace=\"default\" shard=1",
        ]
    );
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
