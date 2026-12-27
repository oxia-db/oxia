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

//! The tests of the close of the shard, and its deletion.

use oxia_proto::io::oxia::proto::v1::Status;
use std::pin::pin;
use std::task::Context;

use super::fixtures::{for_each_failing_op, panicking_waker, simulate};
use super::requests::{
    become_leader, become_leader_request, delete_shard, follower_head, get, new_term, write,
};
use crate::error::ShardError;
use crate::state::ShardState;
use crate::state::leader::tests::fixtures::leader_of;
use crate::tests::files::close_files;
use crate::{NewFollower, Role, ShardControl, ShardReplication, ShardWriter};
use oxia_async::CancellationToken;
use oxia_db::tests::{CapturedLogs, poll_now, put, puts};
use oxia_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_key::compare::Encoder;
use oxia_proto::replication::Feature;
use oxia_rt::yield_now;
use oxia_stream::LocalClient;
use std::time::Duration;

/// The close waits for the reads in progress, which hold the database.
#[compio::test]
async fn test_leader_controller_close_waits_for_the_reads() {
    simulate(async |env| {
        let lc = env.open().await;
        let db = lc.db().await.unwrap();
        let closed = oxia_rt::timeout(Duration::from_millis(50), lc.close());
        assert!(closed.await.is_err(), "closed under a read");
        drop(db);
        lc.close().await;
    })
    .await;
}

/// A leader whose quorum has ended, as its shard closes, does nothing more for the coordinator.
#[compio::test]
async fn test_leader_controller_changes_nothing_once_its_quorum_ended() {
    simulate(async |env| {
        let (shard, files) = env.open_files().await;
        let (state, ctx) = (ShardState::new(&shard, files), CancellationToken::new());
        let (state, fenced) = state.new_term(&shard, Some(1), None).await;
        fenced.unwrap();
        let leadership = become_leader_request(1, 2, &[]);
        let (state, led) = state
            .unwrap()
            .become_leader(&shard, &ctx, &leadership)
            .await;
        led.unwrap();
        let state = state.unwrap();
        let leader = leader_of(&state);
        leader.quorum().ctx().cancel();
        let follower = NewFollower {
            term: 1,
            head: follower_head("f1", (INVALID_TERM, INVALID_OFFSET), None),
            ..NewFollower::default()
        };
        for refused in [
            leader.add_follower(&ctx, &follower).await,
            leader.freeze(true).await.map(drop),
        ] {
            let err = refused.unwrap_err();
            assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        }
        let (log, db, _) = state.stop().await;
        close_files(log, db).await.unwrap();
    })
    .await;
}

/// A member that starts to lead as its shard closes hears that it is closed, whenever that is, though
/// its quorum ends first, and drops the entry that it waits for.
#[compio::test]
async fn test_leader_controller_become_leader_hears_that_the_shard_closes() {
    for turns in 0..10 {
        simulate(async move |env| {
            env.append_writes(0..1).await;
            let (shard, files) = env.open_files().await;
            let (state, fenced) = ShardState::new(&shard, files)
                .new_term(&shard, Some(2), None)
                .await;
            fenced.unwrap();
            let state = state.unwrap();
            let ctx = shard.inner.tasks.ctx().child_token();
            // No other member holds its entries
            let leadership = become_leader_request(2, 2, &[]);
            let mut leading = pin!(state.become_leader(&shard, &ctx, &leadership));
            for _ in 0..turns {
                assert!(poll_now(leading.as_mut()).is_pending());
                yield_now().await;
            }
            assert!(poll_now(leading.as_mut()).is_pending());
            shard.inner.tasks.ctx().cancel();
            yield_now().await;
            let (state, led) = leading.await;
            let err = led.unwrap_err();
            assert!(matches!(err, ShardError::Closed), "{turns}: {err}");
            let (log, db, _) = state.unwrap().stop().await;
            close_files(log, db).await.unwrap();
        })
        .await;
    }
}

/// A closed leader rejects the calls of the election, as Go's
/// `ErrResourceUnavailable`.
#[compio::test]
async fn test_leader_controller_new_term_and_become_leader_fail_when_closed() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.close().await;
        assert_eq!(lc.settled_role().await, Role::NotMember);
        let err = new_term(&lc, 2).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        assert_eq!(err.to_string(), "oxia: resource unavailable");
        let err = become_leader(&lc, 1, 1, &[]).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = write(&lc, "a").await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
}

/// The deletion of the shard removes its log and its database: a leader opened
/// again starts from nothing.
#[compio::test]
async fn test_leader_controller_delete_shard() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        delete_shard(&lc, 1).await.unwrap();
        assert_eq!(lc.settled_role().await, Role::NotMember);
        let err = delete_shard(&lc, 1).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");

        let lc = env.open().await;
        assert_eq!(lc.term().await, INVALID_TERM);
        assert_eq!(lc.log().await.last_offset(), INVALID_OFFSET);
        assert_eq!(
            get(&lc.db().await.unwrap(), "a").await.status,
            Status::KEY_NOT_FOUND
        );
        lc.close().await;
    })
    .await;
}

/// The deletion of a term before the shard's is refused, and the shard goes on.
#[compio::test]
async fn test_leader_controller_delete_shard_of_an_earlier_term() {
    simulate(async |env| {
        let lc = env.leader(2).await;
        write(&lc, "a").await.unwrap();
        let err = delete_shard(&lc, 1).await.unwrap_err();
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
        assert_eq!(lc.settled_role().await, Role::Leader);
        assert_eq!(lc.term().await, 2);
        assert_eq!(get(&lc.db().await.unwrap(), "a").await.status, Status::OK);
        write(&lc, "b").await.unwrap();
        lc.close().await;
    })
    .await;
}

/// The deletion fails when the removal of the database fails, after the log is
/// gone. Not in the Go tests.
#[compio::test]
async fn test_leader_controller_delete_shard_fails_when_the_database_fails() {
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
        })
        .await;
    }
    assert!(failed > 0);
}

#[compio::test]
async fn test_leader_controller_closed() {
    simulate(async |env| {
        let lc = env.open().await;
        assert_eq!(lc.term().await, INVALID_TERM);
        assert_eq!(lc.settled_role().await, Role::NotMember);
        lc.close().await;

        let err = new_term(&lc, 2).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = become_leader(&lc, 2, 1, &[]).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
}

#[compio::test]
async fn test_new_leader_controller_fails_when_the_database_or_the_log_fail() {
    // Its shards may fail to close
    let _logs = CapturedLogs::new(tracing::Level::ERROR);
    let mut db_errors = 0;
    for_each_failing_op(async |n| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            write(&lc, "a").await.unwrap();
            lc.close().await;

            let (opened, failed) = env.failing_at(n, async || env.try_open().await).await;
            match opened {
                // A store change that failed after the open leaves a store that
                // records no more: its close fails
                Ok(lc) => {
                    lc.close().await;
                }
                Err(ShardError::DatabaseFailed(_)) => db_errors += 1,
                Err(ShardError::SnapshotRemovalFailed(_)) => {}
                Err(err) => panic!("{err}"),
            }
            // As after a restart: a store whose MANIFEST failed records no more
            let lc = env.cold().open().await;
            assert_eq!(lc.term().await, 1);
            lc.close().await;
            failed
        })
        .await
    })
    .await;
    assert!(db_errors > 0);
}

#[compio::test]
async fn test_leader_controller_is_feature_enabled_after_close() {
    simulate(async |env| {
        let lc = env
            .leader_with(Encoder::Hierarchical, &[Feature::FEATURE_DB_CHECKSUM])
            .await;
        env.eventually(async || lc.has_feature(Feature::FEATURE_DB_CHECKSUM).await)
            .await;
        lc.close().await;
        assert!(!lc.has_feature(Feature::FEATURE_DB_CHECKSUM).await);
    })
    .await;
}

/// Whatever ends a term, its log comes back whole, with nothing in flight: every write that the leader
/// took is there, and has its answer.
#[compio::test]
async fn the_log_of_a_term_that_ends_has_the_writes_in_flight() {
    for change in ["new term", "truncate", "snapshot"] {
        simulate(async |env| {
            let lc = env.leader(1).await;
            let mut written = Vec::new();
            for key in ["a", "b", "c"] {
                written.push(lc.write(puts(vec![put(key, "v")])).await.unwrap());
            }
            match change {
                "new term" => {
                    let fenced = new_term(&lc, 2).await.unwrap();
                    let head = fenced.head_entry_id;
                    assert_eq!((head.term, head.offset), (1, 2));
                }
                "truncate" => {
                    assert_eq!(lc.truncate(1, 2).await.unwrap(), 2);
                }
                _ => {
                    let (leader, requests, replies) = LocalClient::open(1);
                    // It sends no chunk: the leader steps down all the same
                    leader.finish().await;
                    let installed = lc.install_snapshot(1, None, requests, replies);
                    installed.await.unwrap();
                }
            }
            assert_ne!(lc.settled_role().await, Role::Leader, "{change}");
            for (answer, offset) in written.into_iter().zip(0..) {
                match answer.await {
                    Ok(_) => {}
                    Err(ShardError::EntryNotApplied { offset: of }) => assert_eq!(of, offset),
                    Err(err) => panic!("{change}: {err}"),
                }
            }
            assert_eq!(lc.log().await.last_offset(), 2, "{change}");
            lc.close().await;
            let lc = env.open().await;
            assert_eq!(lc.log().await.last_offset(), 2, "{change}");
            lc.close().await;
        })
        .await;
    }
}

/// A term whose quorum has a task that panicked doesn't end as one that ended well: nobody knows what
/// became of what was in flight, and the shard goes on with none of it.
#[compio::test]
async fn a_term_whose_quorum_panicked_does_not_end_well() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let quorum = lc.quorum().await;
        let mut settled = pin!(quorum.settle());
        let waker = panicking_waker();
        let polled = settled.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(polled.is_pending());

        let err = new_term(&lc, 2).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = lc.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        lc.close().await;
    })
    .await;
}
