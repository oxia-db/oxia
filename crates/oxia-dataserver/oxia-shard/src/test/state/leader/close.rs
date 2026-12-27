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
use std::rc::Rc;
use std::task::Context;

use super::fixtures::{NAMESPACE, for_each_failing_op, panicking_waker, simulate};
use super::requests::{
    become_leader, become_leader_request, delete_shard, follower_head, get, new_term, write,
};
use crate::error::ShardError;
use crate::state::ShardState;
use crate::state::leader::quorum::{MAX_UNAPPLIED_WRITES, Proposal, ProposalWriter};
use crate::state::leader::tests::fixtures::leader_of;
use crate::storage;
use crate::{Leadership, NewFollower, Observer, Role, ShardControl, ShardReplication, ShardWriter};
use oxia_async::CancellationToken;
use oxia_db::tests::{poll_now, put, puts};
use oxia_db::{Database, INVALID_OFFSET, INVALID_TERM};
use oxia_key::compare::Encoder;
use oxia_proto::replication::Feature;
use oxia_rt::{spawn, yield_now};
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
        lc.close().await.unwrap();
    })
    .await;
}

/// The handles of a leader on the database go with its role: those of its apply, of the streams to
/// its members, one of which gets a snapshot, of its own tasks, and of what the clients see. The
/// quorum has none: a call that still has it doesn't hold the files. Not in the Go tests.
#[compio::test]
async fn test_leader_controller_stop_drops_its_handles_on_the_database() {
    simulate(async |env| {
        let env = env.with_checksum_interval(Duration::from_millis(10));
        *env.replication_provider.send_snapshot.borrow_mut() = Box::new(|_| Ok(()));
        env.replication_provider.block_snapshot.set(true);
        let (shard_ctx, files) = env.open_files().await;
        let (state, ctx) = (ShardState::new(&shard_ctx, files), CancellationToken::new());
        let (state, fenced) = state.new_term(&shard_ctx, Some(1), None).await;
        fenced.unwrap();
        let invalid = (INVALID_TERM, INVALID_OFFSET);
        let leadership = Leadership {
            features_supported: vec![Feature::FEATURE_DB_CHECKSUM.into()],
            ..become_leader_request(1, 2, &[("f1", invalid.0, invalid.1)])
        };
        let (state, led) = state
            .unwrap()
            .become_leader(&shard_ctx, &ctx, &leadership)
            .await;
        led.unwrap();
        let state = state.unwrap();
        let leader = leader_of(&state);
        let quorum = Rc::clone(leader.quorum());
        let write = Proposal::Write(puts(vec![put("a", "a")]));
        quorum.write(write).await.unwrap().await.unwrap();
        let observer = NewFollower {
            term: 1,
            head: follower_head("observer-1", invalid, None),
            observer: Some(Observer {
                target_shard: Some(7),
                ..Observer::default()
            }),
            ..NewFollower::default()
        };
        leader.add_follower(&ctx, &observer).await.unwrap();
        env.eventually(async || env.replication_provider.snapshot_sends.get() == 1)
            .await;
        // The leader, its worker, what the clients see, the records of the checksum, and the two
        // members
        let db = format!("{:?}", state.reader());
        assert_eq!(db, "DbReader { handles: 6, .. }");

        let (log, db, _) = state.stop().await;
        assert_eq!(format!("{:?}", db.reader()), "DbReader { handles: 1, .. }");
        assert_eq!(env.replication_provider.open.get(), 0);
        let closed = oxia_rt::timeout(Duration::from_secs(10), storage::close(log, db)).await;
        closed.expect("the quorum holds the database").unwrap();
        let err = quorum.write(Proposal::NoOp).await.unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
    })
    .await;
}

/// A leader whose quorum has ended, as its shard closes, does nothing more for the coordinator.
#[compio::test]
async fn test_leader_controller_changes_nothing_once_its_quorum_ended() {
    simulate(async |env| {
        let (shard_ctx, files) = env.open_files().await;
        let (state, ctx) = (ShardState::new(&shard_ctx, files), CancellationToken::new());
        let (state, fenced) = state.new_term(&shard_ctx, Some(1), None).await;
        fenced.unwrap();
        let leadership = become_leader_request(1, 2, &[]);
        let (state, led) = state
            .unwrap()
            .become_leader(&shard_ctx, &ctx, &leadership)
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
        storage::close(log, db).await.unwrap();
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
            let (shard_ctx, files) = env.open_files().await;
            let (state, fenced) = ShardState::new(&shard_ctx, files)
                .new_term(&shard_ctx, Some(2), None)
                .await;
            fenced.unwrap();
            let state = state.unwrap();
            let ctx = shard_ctx.tasks.ctx().child_token();
            // No other member holds its entries
            let leadership = become_leader_request(2, 2, &[]);
            let mut leading = pin!(state.become_leader(&shard_ctx, &ctx, &leadership));
            for _ in 0..turns {
                assert!(poll_now(leading.as_mut()).is_pending());
                yield_now().await;
            }
            assert!(poll_now(leading.as_mut()).is_pending());
            shard_ctx.tasks.ctx().cancel();
            yield_now().await;
            let (state, led) = leading.await;
            let err = led.unwrap_err();
            assert!(matches!(err, ShardError::Closed), "{turns}: {err}");
            let (log, db, _) = state.unwrap().stop().await;
            storage::close(log, db).await.unwrap();
        })
        .await;
    }
}

/// A leader without a majority ends all the same: a session whose creation waits for room, behind the
/// writes that nothing commits, is in no log, and one whose creation is in the log isn't applied. The
/// quorum and the worker say so, before the sessions wait for both.
#[compio::test]
async fn test_leader_controller_closes_with_sessions_that_wait_for_room() {
    simulate(async |env| {
        let (shard_ctx, files) = env.open_files().await;
        let (state, fenced) = ShardState::new(&shard_ctx, files)
            .new_term(&shard_ctx, Some(1), None)
            .await;
        fenced.unwrap();
        // No other member holds its entries
        let (leadership, ctx) = (become_leader_request(1, 2, &[]), CancellationToken::new());
        let (state, led) = state
            .unwrap()
            .become_leader(&shard_ctx, &ctx, &leadership)
            .await;
        led.unwrap();
        let state = state.unwrap();
        let leader = leader_of(&state);
        let quorum = Rc::clone(leader.quorum());
        let mut in_the_log = Vec::new();
        for _ in 1..MAX_UNAPPLIED_WRITES {
            in_the_log.push(quorum.write(Proposal::NoOp).await.unwrap());
        }
        let created = [(); 3].map(|()| {
            let sessions = Rc::clone(&leader.sessions);
            spawn(async move { sessions.create_session(5000, b"client").await })
        });
        for _ in 0..10 {
            yield_now().await;
        }

        let stopped = oxia_rt::timeout(Duration::from_secs(10), state.stop()).await;
        let (log, db, _) = stopped.expect("the leader waits for room");
        let last = MAX_UNAPPLIED_WRITES as i64 - 1;
        assert_eq!(log.reader().last_offset(), last);
        let [first, second, third] = created;
        let err = first.await.unwrap().unwrap_err();
        assert!(
            matches!(err, ShardError::EntryNotApplied { offset } if offset == last),
            "{err}"
        );
        for waited in [second, third] {
            let err = waited.await.unwrap().unwrap_err();
            assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        }
        storage::close(log, db).await.unwrap();
    })
    .await;
}

/// The clients of a leader that ends hear at once that it doesn't lead any more, while it still
/// waits for the reads in progress. Not in the Go tests.
#[compio::test]
async fn test_leader_controller_ends_for_its_clients_first() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let reading = lc.reading().await.unwrap();
        let deleting = spawn({
            let lc = Rc::clone(&lc);
            async move { delete_shard(&lc, 1).await }
        });
        env.eventually(async || lc.reading().await.is_err()).await;
        let err = write(&lc, "a").await.unwrap_err();
        // Its files are going
        let role = Role::NotMember;
        assert!(
            matches!(err, ShardError::NotLeader { role: r } if r == role),
            "{err}"
        );

        drop(reading);
        deleting.await.unwrap().unwrap();
        let err = write(&lc, "a").await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
}

/// A closed leader rejects the calls of the election, as Go's
/// `ErrResourceUnavailable`.
#[compio::test]
async fn test_leader_controller_new_term_and_become_leader_fail_when_closed() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.close().await.unwrap();
        assert_eq!(lc.role().await, Role::NotMember);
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
        assert_eq!(lc.role().await, Role::NotMember);
        let err = delete_shard(&lc, 1).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");

        let lc = env.open().await;
        assert_eq!(lc.term().await, INVALID_TERM);
        assert_eq!(lc.log().await.last_offset(), INVALID_OFFSET);
        assert_eq!(
            get(&lc.db().await.unwrap(), "a").await.status,
            Status::KEY_NOT_FOUND
        );
        lc.close().await.unwrap();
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
        assert_eq!(lc.role().await, Role::Leader);
        assert_eq!(lc.term().await, 2);
        assert_eq!(get(&lc.db().await.unwrap(), "a").await.status, Status::OK);
        write(&lc, "b").await.unwrap();
        lc.close().await.unwrap();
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
        assert_eq!(lc.role().await, Role::NotMember);
        lc.close().await.unwrap();

        let err = new_term(&lc, 2).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = become_leader(&lc, 2, 1, &[]).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
}

#[compio::test]
async fn test_new_leader_controller_fails_when_the_database_or_the_log_fail() {
    let mut db_errors = 0;
    for_each_failing_op(async |n| {
        simulate(async |env| {
            let lc = env.leader(1).await;
            write(&lc, "a").await.unwrap();
            lc.close().await.unwrap();

            let (opened, failed) = env.failing_at(n, async || env.try_open().await).await;
            match opened {
                // A store change that failed after the open leaves a store that
                // records no more: its close fails
                Ok(lc) => {
                    let _ = lc.close().await;
                }
                Err(ShardError::DatabaseFailed(_)) => db_errors += 1,
                Err(ShardError::SnapshotRemovalFailed(_)) => {}
                Err(err) => panic!("{err}"),
            }
            // As after a restart: a store whose MANIFEST failed records no more
            let lc = env.cold().open().await;
            assert_eq!(lc.term().await, 1);
            lc.close().await.unwrap();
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
        lc.close().await.unwrap();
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
                    assert_eq!(lc.truncate(NAMESPACE, 1, 2).await.unwrap(), 2);
                }
                _ => {
                    let (leader, requests, replies) = LocalClient::open(1);
                    // It sends no chunk: the leader steps down all the same
                    leader.finish().await;
                    let installed = lc.install_snapshot(NAMESPACE, 1, None, requests, replies);
                    installed.await.unwrap();
                }
            }
            assert_ne!(lc.role().await, Role::Leader, "{change}");
            for (answer, offset) in written.into_iter().zip(0..) {
                match answer.await {
                    Ok(_) => {}
                    Err(ShardError::EntryNotApplied { offset: of }) => assert_eq!(of, offset),
                    Err(err) => panic!("{change}: {err}"),
                }
            }
            assert_eq!(lc.log().await.last_offset(), 2, "{change}");
            lc.close().await.unwrap();
            let lc = env.open().await;
            assert_eq!(lc.log().await.last_offset(), 2, "{change}");
            lc.close().await.unwrap();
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
        lc.close().await.unwrap();
    })
    .await;
}
