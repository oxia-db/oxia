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

//! The expiry, with a quorum that answers its writes when the test says so.

use std::cell::RefCell;

use oxia_ds_db::kvstore::tests::kv_metric;
use oxia_ds_db::tests::poll_now;
use tokio::sync::Notify;

use super::*;
use crate::error::ShardError;
use crate::state::leader::session::live::LiveSessions;
use crate::state::leader::session::records::Records;
use crate::state::leader::session::tests::*;
use crate::state::leader::tests::{SHARD, capture_logs, simulate};

/// A write that the quorum refuses, as it is frozen for a split, is answered at once, though one
/// from before is in flight. The session that it would have closed is gone all the same.
#[compio::test]
async fn a_write_that_the_quorum_refuses_is_answered_at_once() {
    let logs = capture_logs(async {
        simulate(async |env| {
            let stored: Vec<_> = (1..=129).map(|id| (id, 0)).chain([(200, 60_000)]).collect();
            let term = Term::new(&env, &stored);
            let quorum = &term.quorum;
            quorum.is_frozen.set(true);
            // The expiry forgets the sessions all the same, batch after batch: the next leader
            // restores them
            term.run().await;
            assert_eq!(term.live(), [200]);

            quorum.is_frozen.set(false);
            let creating = term.create("a").await;
            quorum.is_frozen.set(true);
            for refused in [
                answer(term.create("b").await).map(drop),
                answer(term.close(200).await),
            ] {
                assert_ended(refused);
            }
            assert_eq!(term.live(), NO_SESSION);

            assert_eq!(quorum.asked(), ["create a"]);
            quorum.answer(Ok(5));
            term.run().await;
            assert_eq!(answer(creating).unwrap(), 5);
        })
        .await;
    })
    .await;
    let failed = "ERROR oxia_ds_shard::state::leader::session::expiry: Failed to delete expired sessions \
                  error=oxia: node is not leader";
    for count in [128, 1] {
        let line = format!("{failed} count={count}");
        assert!(logs.contains(&line), "{count}: {logs:#?}");
    }
}

/// The sessions that are due expire in batches, one at a time, in the order of their deadlines.
/// The calls of the clients go on meanwhile.
#[compio::test]
async fn an_expiry_deletes_a_batch_at_a_time() {
    simulate(async |env| {
        let namespace = "sessions-batches";
        let stored: Vec<_> = (1..=266).map(|id| (id, 0)).collect();
        let term = Term::in_namespace(&env, namespace, &stored);
        let deletion =
            |ids: std::ops::RangeInclusive<i64>| format!("delete {:?}", ids.collect::<Vec<_>>());
        term.run().await;
        assert_eq!(term.quorum.asked(), [deletion(1..=128)]);
        let creating = term.create("a").await;
        assert_eq!(term.quorum.asked(), ["create a"]);
        assert_eq!(term.live().len(), 266);

        term.quorum.answer(Ok(300));
        term.run().await;
        assert_eq!(term.live(), (129..=266).collect::<Vec<_>>());
        assert_eq!(term.quorum.asked(), [deletion(129..=256)]);
        term.quorum.answer(Ok(301));
        term.run().await;
        assert_eq!(answer(creating).unwrap(), 301);
        term.quorum.answer(Ok(302));
        term.run().await;
        assert_eq!(term.quorum.asked(), [deletion(257..=266)]);
        term.quorum.answer(Ok(303));
        term.run().await;
        assert_eq!(term.quorum.asked(), NOTHING);
        assert_eq!(term.live(), [301]);
        let expired = kv_metric("oxia_server_sessions_expired_count_total", namespace);
        assert_eq!(expired, Some(266.0));
    })
    .await;
}

/// A client that keeps its session alive while the batch before it is in flight saves it: a batch
/// is checked again right before it is written.
#[compio::test]
async fn test_session_manager_expire_sessions_skips_refreshed_batch() {
    simulate(async |_| {
        let quorum = Rc::<FakeQuorum>::default();
        let mut live = LiveSessions::new(&[]);
        for id in 1..=129 {
            live.start_session(id, 10_000, b"client", at(0));
        }
        let due = live.collect_due_sessions(at(10));
        let state = State {
            live: RefCell::new(live),
            records: Records::new(SHARD, Rc::clone(&quorum)),
            started: Notify::new(),
        };
        let (first, second) = due.split_at(EXPIRY_BATCH_SIZE);
        let ctx = CancellationToken::new();
        let mut expiring = Box::pin(state.expire(&ctx, first, at(10)));
        assert!(poll_now(expiring.as_mut()).is_pending());
        assert_eq!(quorum.asked().len(), 1);

        state.live.borrow().keep_alive(129, at(11)).unwrap();
        quorum.answer(Ok(200));
        assert!(poll_now(expiring).is_ready());
        assert!(poll_now(state.expire(&ctx, second, at(11))).is_ready());
        assert_eq!(quorum.asked(), NOTHING);
        let live = state.live.borrow();
        assert_eq!(live.ids(), [129]);
        assert_eq!(live.next_deadline(), Some(at(21)));
    })
    .await;
}

/// The end of the term fails the deletion that is in flight, which is no error: the next leader restores the
/// sessions, and expires them.
#[compio::test]
async fn an_expiry_that_the_end_of_the_term_stops_is_no_error() {
    let logs = capture_logs(async {
        simulate(async |_| {
            let quorum = Rc::<FakeQuorum>::default();
            let mut live = LiveSessions::new(&[]);
            live.start_session(1, 10_000, b"client", at(0));
            let due = live.collect_due_sessions(at(10));
            let state = State {
                live: RefCell::new(live),
                records: Records::new(SHARD, Rc::clone(&quorum)),
                started: Notify::new(),
            };
            let ctx = CancellationToken::new();
            let mut expiring = Box::pin(state.expire(&ctx, &due, at(10)));
            assert!(poll_now(expiring.as_mut()).is_pending());
            ctx.cancel();
            quorum.answer(Err(ShardError::EntryNotApplied { offset: 5 }));
            assert!(poll_now(expiring).is_ready());
            assert_eq!(state.live.borrow().ids(), NO_SESSION);
        })
        .await;
    })
    .await;
    assert!(!logs.iter().any(|line| line.contains("ERROR")), "{logs:#?}");
    let left = "Left the expired sessions to the next leader";
    assert!(logs.iter().any(|line| line.contains(left)), "{logs:#?}");
}

/// A keep-alive that comes once the deletion of its session is in flight is too late: its client
/// hears so from the next one, as with Go's.
#[compio::test]
async fn a_keep_alive_does_not_stop_a_deletion_that_is_in_flight() {
    simulate(async |env| {
        let term = Term::new(&env, &[(1, 0)]);
        term.run().await;
        assert_eq!(term.quorum.asked(), ["delete [1]"]);
        term.sessions.keep_alive(1).unwrap();

        term.quorum.answer(Ok(5));
        term.run().await;
        let err = term.sessions.keep_alive(1).unwrap_err();
        assert!(matches!(err, ShardError::SessionNotFound), "{err}");
        assert_eq!(term.quorum.asked(), NOTHING);
    })
    .await;
}

/// A client that closes its session while it expires has its key deleted twice, as with Go's,
/// whether its batch is in flight, or waits for the one before. It leaves the live ones once.
#[compio::test]
async fn a_session_that_is_closed_while_it_expires_is_deleted_twice() {
    simulate(async |env| {
        let namespace = "sessions-closed-while-they-expire";
        let stored: Vec<_> = (1..=129).map(|id| (id, 0)).collect();
        let term = Term::in_namespace(&env, namespace, &stored);
        term.run().await;
        assert_eq!(term.quorum.asked().len(), 1);
        let closing = [term.close(1).await, term.close(129).await];
        assert_eq!(term.quorum.asked(), ["delete [1]", "delete [129]"]);
        assert_eq!(term.live(), (2..=128).collect::<Vec<_>>());

        term.quorum.answer(Ok(200));
        term.run().await;
        assert_eq!(term.quorum.asked(), ["delete [129]"]);
        for offset in 201..=203 {
            term.quorum.answer(Ok(offset));
        }
        term.run().await;
        for closed in closing {
            answer(closed).unwrap();
        }
        let value = |name| kv_metric(name, namespace);
        assert_eq!(value("oxia_server_sessions_closed_count_total"), Some(2.0));
        let expired = value("oxia_server_sessions_expired_count_total");
        assert_eq!(expired, Some(129.0));
        assert_eq!(value("oxia_server_session_active_count"), Some(0.0));
    })
    .await;
}

/// As the term ends, the quorum says what became of what is in flight, and the clients hear it. It
/// refuses the writes that come later, whose clients hear that the term has ended.
#[compio::test]
async fn a_term_that_ends_answers_what_is_in_flight() {
    simulate(async |env| {
        let term = Term::new(&env, &[(1, 0), (2, 60_000), (3, 60_000)]);
        term.run().await;
        let creating = [term.create("a").await, term.create("b").await];
        let closing = term.close(2).await;
        let asked = ["delete [1]", "create a", "create b", "delete [2]"];
        assert_eq!(term.quorum.asked(), asked);
        let mut waiting = Box::pin(term.sessions.close_session(3));
        assert!(poll_now(waiting.as_mut()).is_pending());

        term.quorum.is_frozen.set(true);
        let mut ending = term.end().await;
        assert_ended(term.sessions.keep_alive(2));
        assert_ended(answer(waiting));
        for answer in [
            Ok(5),
            Ok(6),
            Err(ShardError::EntryNotApplied { offset: 7 }),
            Err(ShardError::EntryNotApplied { offset: 8 }),
        ] {
            assert!(poll_now(ending.as_mut()).is_pending());
            term.quorum.answer(answer);
            term.run().await;
        }
        assert!(poll_now(ending.as_mut()).is_ready());
        let [created, not_applied] = creating.map(answer);
        assert_eq!(created.unwrap(), 6);
        let err = not_applied.unwrap_err();
        assert!(
            matches!(err, ShardError::EntryNotApplied { offset: 7 }),
            "{err}"
        );
        let err = answer(closing).unwrap_err();
        assert!(
            matches!(err, ShardError::EntryNotApplied { offset: 8 }),
            "{err}"
        );
        assert_eq!(term.quorum.asked(), NOTHING);
    })
    .await;
}

/// The expiry of a term that ended deletes nothing, though sessions are due: neither the first
/// batch nor the next. The next leader restores them.
#[compio::test]
async fn test_session_manager_expire_sessions_of_a_stopped_manager() {
    simulate(async |env| {
        let stored: Vec<_> = (1..=129).map(|id| (id, 0)).collect();
        for batches in [0, 1] {
            let term = Term::new(&env, &stored);
            for _ in 0..batches {
                term.run().await;
                assert_eq!(term.quorum.asked().len(), 1);
                term.quorum.answer(Ok(200));
            }
            let mut ending = term.end().await;
            assert!(poll_now(ending.as_mut()).is_ready());
            assert_eq!(term.quorum.asked(), NOTHING, "after {batches}");
        }
    })
    .await;
}

/// Once their term ended, the sessions are dropped, and the calls for them fail with NotLeader,
/// which the clients retry on the leader of the shard: it restores the sessions from the database.
#[compio::test]
async fn test_session_manager_stop() {
    simulate(async |env| {
        let namespace = "sessions-stopped";
        let active = || kv_metric("oxia_server_session_active_count", namespace);
        let term = Term::in_namespace(&env, namespace, &[(1, 10_000)]);
        term.run().await;
        assert_eq!(active(), Some(1.0));
        let mut ending = term.end().await;
        assert!(poll_now(ending.as_mut()).is_ready());
        assert_eq!(term.live(), NO_SESSION);
        assert_eq!(active(), Some(0.0));
        for ended in [
            term.sessions.keep_alive(1),
            term.sessions.close_session(1).await,
            term.sessions.create_session(10_000, b"a").await.map(drop),
        ] {
            assert_ended(ended);
        }
    })
    .await;
}

/// Every shard that leads has the future of this loop.
#[compio::test]
async fn the_future_of_the_loop_is_small() {
    let state = Rc::new(State {
        live: RefCell::new(LiveSessions::new(&[])),
        records: Records::new(SHARD, Rc::<FakeQuorum>::default()),
        started: Notify::new(),
    });
    let size = size_of_val(&expire_sessions(CancellationToken::new(), state));
    assert!(size <= 1024, "{size}");
}
