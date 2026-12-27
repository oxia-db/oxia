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

use std::pin::pin;
use std::task::Poll;

use crate::{NewTermConfig, Role, Shard, ShardControl, ShardSession, ShardWriter};
use oxia_proto::io::oxia::proto::v1::Status;

use oxia_db::tests::{control_entry, feature_enable, poll_now, put, puts};

use super::fixtures::{NAMESPACE, simulate};
use super::requests::{
    become_leader, capture_logs, delete_shard, freeze, new_term, new_term_with_features,
    read_value, write,
};
use crate::error::ShardError;
use buffa::EnumValue;
use oxia_db::{DbError, INVALID_OFFSET};
use oxia_proto::replication::Feature;
use oxia_rt::yield_now;

#[compio::test]
async fn test_leader_controller_is_feature_enabled() {
    simulate(async |env| {
        let lc = env.open().await;
        assert!(!lc.has_feature(Feature::FEATURE_DB_CHECKSUM).await);
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[Feature::FEATURE_DB_CHECKSUM])
            .await
            .unwrap();
        env.eventually(async || lc.has_feature(Feature::FEATURE_DB_CHECKSUM).await)
            .await;
        assert!(!lc.has_feature(Feature::FEATURE_UNKNOWN).await);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_is_feature_enabled_no_features() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        assert!(!lc.has_feature(Feature::FEATURE_DB_CHECKSUM).await);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_get_status() {
    simulate(async |env| {
        let lc = env.open().await;
        let status = lc.get_status().await.unwrap();
        assert_eq!(
            (status.head_offset, status.commit_offset),
            (INVALID_OFFSET, INVALID_OFFSET)
        );
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        write(&lc, "a").await.unwrap();
        write(&lc, "b").await.unwrap();

        let status = lc.get_status().await.unwrap();
        assert_eq!(status.term, 2);
        assert_eq!(status.role, Role::Leader);
        assert_eq!(status.head_offset, 1);
        assert_eq!(status.commit_offset, 1);
        let stats = status.stats.unwrap();
        assert!(stats.db_size_bytes > 0);
        assert_eq!(stats.write_ops_total, 2);
        lc.close().await.unwrap();
    })
    .await;
}

/// The head of a leader is the last entry that its disk holds, as Go's: the log can still drop one
/// that is on its way there.
#[compio::test]
async fn test_leader_controller_get_status_has_the_head_that_the_disk_holds() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let (log, quorum) = (lc.log().await, lc.quorum().await);
        let written = lc.write(puts(vec![put("a", "a")])).await.unwrap();
        while log.next_offset() == 0 {
            yield_now().await;
        }
        let head_offset = || quorum.env().published.status().unwrap().head_offset;
        assert_eq!(head_offset(), INVALID_OFFSET);
        written.await.unwrap();
        assert_eq!(head_offset(), 0);
        lc.close().await.unwrap();
    })
    .await;
}

/// A closed shard has no status, and refuses its deletion.
#[compio::test]
async fn test_leader_controller_get_status_and_delete_shard_once_closed() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.close().await.unwrap();
        let err = lc.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = delete_shard(&lc, 1).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_get_status_reports_term_features() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let status = lc.get_status().await.unwrap();
        assert_eq!(status.term_features, Some(Vec::new()));

        let checksum = [Feature::FEATURE_DB_CHECKSUM];
        new_term_with_features(&lc, 2, &checksum).await;
        become_leader(&lc, 2, 1, &checksum).await.unwrap();
        let status = lc.get_status().await.unwrap();
        assert_eq!(status.term, 2);
        assert_eq!(
            status.term_features,
            Some(vec![EnumValue::from(Feature::FEATURE_DB_CHECKSUM)])
        );
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_error_messages() {
    simulate(async |env| {
        let lc = env.open().await;
        let error = ShardError::from(lc.wal().await.truncate(6).await.unwrap_err());
        assert_eq!(error.to_string(), "the offset is past the head 0");
        let err = ShardError::DatabaseFailed(DbError::Closed);
        assert_eq!(err.to_string(), "the database is closed");
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_logs() {
    let logs = capture_logs(async {
        simulate(async |env| {
            env.apply(&control_entry(
                0,
                feature_enable(&[Feature::FEATURE_DB_CHECKSUM]),
            ))
            .await;
            let lc = env.shard();
            let config = NewTermConfig {
                features: vec![EnumValue::from(999)],
                ..NewTermConfig::default()
            };
            lc.new_term(NAMESPACE, Some(1), Some(config))
                .await
                .unwrap_err();
            new_term(&lc, 1).await.unwrap();
            become_leader(&lc, 1, 1, &[]).await.unwrap_err();
            become_leader(&lc, 1, 1, &[Feature::FEATURE_DB_CHECKSUM])
                .await
                .unwrap();
            delete_shard(&lc, 0).await.unwrap_err();
            new_term(&lc, 2).await.unwrap();
            become_leader(&lc, 2, 1, &[Feature::FEATURE_DB_CHECKSUM])
                .await
                .unwrap();
            delete_shard(&lc, 2).await.unwrap();
        })
        .await;
    })
    .await;
    // The log tells what happens to it on a task of its own, whenever that runs
    let logs: Vec<_> = logs
        .iter()
        .filter(|line| !line.contains(" oxia_shard::storage::log::"))
        .collect();
    assert_eq!(
        logs,
        [
            "INFO oxia_shard::shard: Opened the shard namespace=\"default\" shard=1 \
             term=-1 commit_offset=0",
            "ERROR oxia_shard::state::fenced: Rejecting new term: it pins features not supported \
             by this binary namespace=\"default\" shard=1 new_term=1 unsupported=[Unknown(999)]",
            "INFO oxia_shard::state::fenced: Shard successfully initialized in new term \
             namespace=\"default\" shard=1 term=1 head_term=-1 head_offset=0 commit_offset=0",
            "INFO oxia_db::session::read: Recovered sessions count=0",
            "WARN oxia_shard::state::leader::become_leader: Refusing to lead: the ensemble does not \
             support features already enabled on the shard namespace=\"default\" shard=1 term=1 \
             missing=[FEATURE_DB_CHECKSUM]",
            "INFO oxia_db::session::read: Recovered sessions count=0",
            "INFO oxia_shard::state::leader::become_leader: Started leading the shard \
             namespace=\"default\" shard=1 term=1",
            "WARN oxia_shard::state::state: Invalid term when deleting shard \
             namespace=\"default\" shard=1 term=1 new_term=0",
            "INFO oxia_shard::state::fenced: Shard successfully initialized in new term \
             namespace=\"default\" shard=1 term=2 head_term=-1 head_offset=0 commit_offset=0",
            "INFO oxia_db::session::read: Recovered sessions count=0",
            "INFO oxia_shard::state::leader::become_leader: Started leading the shard \
             namespace=\"default\" shard=1 term=2",
            "INFO oxia_shard::state::state: Deleting shard namespace=\"default\" shard=1 \
             term=2",
        ]
    );
}

#[compio::test]
async fn test_leader_controller_freeze() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();

        let head_offset = freeze(&lc, 1, true).await.unwrap();
        assert_eq!(head_offset, 0);
        assert_eq!(lc.role().await, Role::Leader);
        assert_eq!(lc.term().await, 1);

        // The writes are refused at once while frozen, and the head doesn't advance
        for refused in [
            poll_now(lc.write(puts(vec![put("b", "b")]))).map_ok(drop),
            poll_now(lc.create_session(5_000, b"client")).map_ok(drop),
            poll_now(lc.close_session(0)),
        ] {
            let refused = matches!(refused, Poll::Ready(Err(ShardError::NotLeader { .. })));
            assert!(refused);
        }
        assert_eq!(lc.get_status().await.unwrap().head_offset, 0);

        // The reads go on
        assert_eq!(read_value(&lc, "a").await, Some(b"a".to_vec()));

        let err = freeze(&lc, 99, false).await.unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");

        freeze(&lc, 1, false).await.unwrap();
        let response = write(&lc, "b").await.unwrap();
        assert_eq!(response.puts[0].status, Status::OK);
        assert_eq!(lc.get_status().await.unwrap().head_offset, 1);

        // A new term clears the freeze, and the fenced shard can't freeze
        new_term(&lc, 2).await.unwrap();
        let err = freeze(&lc, 2, true).await.unwrap_err();
        assert!(
            matches!(err, ShardError::NotLeader { role: Role::Fenced }),
            "{err}"
        );

        lc.close().await.unwrap();
    })
    .await;
}

/// As Go's `TestLeaderController_FreezeCoversAcceptedWrites`: the write is
/// appended, and not synced, when the freeze comes, whose head offset covers
/// it.
#[compio::test]
async fn test_leader_controller_freeze_covers_accepted_writes() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let log = lc.log().await;
        let written = lc.write(puts(vec![put("a", "a")])).await.unwrap();
        assert_eq!(log.last_offset(), INVALID_OFFSET);

        let head_offset = freeze(&lc, 1, true).await.unwrap();
        assert_eq!(head_offset, 0);
        written.await.unwrap();

        lc.close().await.unwrap();
    })
    .await;
}

/// A leader refuses the writes at once before its quorum does, for a split, and until its quorum takes
/// them again: it refuses none that it took.
#[compio::test]
async fn test_leader_controller_refuses_no_write_that_it_took_as_it_freezes_or_thaws() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        for frozen in [true, false] {
            let mut changed = pin!(freeze(&lc, 1, frozen));
            let mut taken = Vec::new();
            while poll_now(changed.as_mut()).is_pending() {
                if let Ok(written) = lc.write(puts(vec![put("a", "a")])).await {
                    taken.push(written);
                }
                yield_now().await;
            }
            for written in taken {
                written.await.unwrap();
            }
            assert_eq!(write(&lc, "b").await.is_err(), frozen);
        }
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_freeze_fails_when_closed() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.close().await.unwrap();
        let err = freeze(&lc, 1, true).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
}
