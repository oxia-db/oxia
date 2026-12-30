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

//! The tests of the changes of a shard: what waits and what doesn't, and how they end.

use std::cell::{Cell, RefCell};
use std::path::PathBuf;
use std::pin::pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::stream;
use oxia_async::CancellationToken;
use oxia_ds_db::tests::{CapturedLogs, poll_now, put, puts};
use oxia_ds_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_key::compare::Encoder;
use oxia_rt::{JoinHandle, spawn, yield_now};

use crate::shard::*;

use crate::state::leader::tests::{
    Env, Lc, NAMESPACE, SHARD, add_follower, add_observer, become_leader, become_leader_request,
    become_leader_with, freeze, new_term, panicking_waker, simulate, write,
};
use crate::{
    NewTermConfig, ShardControl, ShardReader, ShardReplication, ShardSession, ShardStatus,
    ShardWriter,
};
use oxia_stream::LocalClient;

/// The calls that wait for a change start in the order in which they came, whoever they are of, and each
/// finds the shard as those before it left it: each of these terms would refuse the one before it.
#[compio::test]
async fn the_calls_that_wait_start_in_their_order() {
    simulate(async |env| {
        let lc = env.open().await;
        // It converts the database, which waits for the reader
        let using = lc.db().await.unwrap();
        let converting = spawn({
            let lc = lc.clone();
            let config = NewTermConfig {
                key_sorting: Some(Encoder::Natural),
                ..NewTermConfig::default()
            };
            async move { lc.new_term(Some(2), Some(config)).await }
        });
        yield_now().await;
        let ended = Rc::new(RefCell::new(Vec::new()));
        let calls: Vec<_> = (3..9)
            .map(|term| {
                let (lc, ended) = (lc.clone(), Rc::clone(&ended));
                spawn(async move {
                    new_term(&lc, term).await.unwrap();
                    ended.borrow_mut().push(term);
                })
            })
            .collect();
        oxia_rt::sleep(Duration::from_millis(50)).await;
        assert!(ended.borrow().is_empty(), "{ended:?}");

        drop(using);
        // The disk of these tests renames no directory
        converting.await.unwrap().unwrap_err();
        for call in calls {
            call.await.unwrap();
        }
        assert_eq!(*ended.borrow(), [3, 4, 5, 6, 7, 8]);
        assert_eq!(lc.settled_role().await, Role::Fenced);
        lc.close().await;
    })
    .await;
}

/// The messages that wait while the files of the shard open aren't lost if those don't: each tries
/// again.
#[compio::test]
async fn the_calls_that_wait_for_files_that_do_not_open_try_again() {
    simulate(async |env| {
        let lc = env.shard();
        env.fs.fail_at(1);
        let mut leading = pin!(lc.lead(become_leader_request(1, 1, &[])));
        assert!(poll_now(leading.as_mut()).is_pending());
        let mut truncating = pin!(lc.truncate(1, 0));
        assert!(poll_now(truncating.as_mut()).is_pending());
        let err = leading.await.unwrap_err();
        assert!(err.to_string().contains("simulated failure"), "{err}");
        let err = truncating.await.unwrap_err();
        let role = Role::NotMember;
        assert!(
            matches!(err, ShardError::RoleInvalid { role: r } if r == role),
            "{err}"
        );
        lc.close().await;
    })
    .await;
}

/// A change goes on to its end without its caller, also one that still waits for its turn.
#[compio::test]
async fn a_change_goes_on_without_its_caller() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        for term in [2, 3] {
            // The caller asks, and goes away: the second one while the first has the turn
            assert!(poll_now(new_term(&lc, term)).is_pending());
        }
        assert_eq!(
            (lc.settled_role().await, lc.term().await),
            (Role::Fenced, 3)
        );

        // This one waits for a client that reads
        become_leader(&lc, 3, 1, &[]).await.unwrap();
        let reading = lc.reading().await.unwrap();
        let mut deleting = Box::pin(lc.delete(3));
        while lc.reading().await.is_ok() {
            assert!(poll_now(deleting.as_mut()).is_pending());
            yield_now().await;
        }
        drop(deleting);
        drop(reading);
        let err = lc.truncate(3, 0).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        assert_eq!(env.open().await.term().await, INVALID_TERM);
    })
    .await;
}

/// The clients of a leader never notice a change that it refuses.
#[compio::test]
async fn a_change_that_is_refused_does_not_interrupt_the_clients() {
    simulate(async |env| {
        let lc = env.leader(2).await;
        let session = lc.create_session(60_000, b"").await.unwrap();
        let is_done = Cell::new(false);
        let changes = async {
            for refused in [
                new_term(&lc, 1).await.map(drop),
                new_term(&lc, 2).await.map(drop),
                become_leader(&lc, 2, 1, &[]).await,
                lc.truncate(1, 0).await.map(drop),
                freeze(&lc, 1, true).await.map(drop),
                lc.remove_observer(&CancellationToken::new(), 3, "observer", 1)
                    .await,
                lc.delete(1).await,
            ] {
                refused.unwrap_err();
            }
            is_done.set(true);
        };
        let clients = async {
            let mut calls = 0;
            while !is_done.get() {
                lc.reading().await.unwrap();
                lc.keep_alive(session).await.unwrap();
                drop(lc.write(puts(vec![put("a", "v")])).await.unwrap());
                calls += 1;
                yield_now().await;
            }
            assert!(calls > 3, "{calls}");
        };
        tokio::join!(changes, clients);
        write(&lc, "b").await.unwrap();
        lc.close().await;
    })
    .await;
}

/// The status of a shard never waits for a change, even one that waits for another server: it is
/// the one from before it. That of a leader that goes on meanwhile is up to date.
#[compio::test]
async fn the_status_does_not_wait_for_a_change() {
    let status = |lc: &Lc| match poll_now(lc.get_status()) {
        Poll::Ready(status) => status.unwrap(),
        Poll::Pending => panic!("it waits"),
    };
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        let electing = elect(&env, &lc).await;
        let before = ShardStatus {
            term: 2,
            role: Role::Fenced,
            head_offset: 1,
            commit_offset: INVALID_OFFSET,
            stats: None,
            term_features: None,
        };
        assert_eq!(status(&lc), before);
        commit(&env);
        electing.await.unwrap().unwrap();

        // The next follower never truncates its log
        env.replication_provider.block_truncate.set(true);
        let adding = spawn({
            let lc = lc.clone();
            async move { add_observer(&lc, 2, "f2", (0, 5), None).await }
        });
        env.eventually(async || !env.replication_provider.truncates.borrow().is_empty())
            .await;
        let written = lc.write(puts(vec![put("b", "b")])).await.unwrap();
        env.replication_provider.append("f1", 2).await;
        env.replication_provider.ack("f1", 2);
        written.await.unwrap();
        let leading = lc.get_status().await.unwrap();
        assert_eq!((leading.role, leading.term), (Role::Leader, 2));
        assert_eq!((leading.head_offset, leading.commit_offset), (2, 2));
        assert_eq!(leading.term_features, Some(Vec::new()));
        assert!(leading.stats.is_some());

        lc.close().await;
        adding.await.unwrap().unwrap_err();
        let closed = poll_now(lc.get_status());
        assert!(matches!(closed, Poll::Ready(Err(ShardError::Closed))));
    })
    .await;
}

/// A leader that ends doesn't say that it leads: a coordinator that checks the shard would take it
/// for a healthy one.
#[compio::test]
async fn the_status_of_a_leader_that_ends_is_not_a_leaders() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        let reading = lc.reading().await.unwrap();
        // It converts the database, which waits for the reader
        let config = NewTermConfig {
            key_sorting: Some(Encoder::Natural),
            ..NewTermConfig::default()
        };
        let fencing = spawn({
            let lc = lc.clone();
            async move { lc.new_term(Some(2), Some(config)).await }
        });
        env.eventually(async || lc.reading().await.is_err()).await;
        let status = lc.get_status().await.unwrap();
        assert_eq!((status.role, status.term), (Role::Fenced, 1));
        assert_eq!((status.head_offset, status.commit_offset), (0, 0));
        assert!(status.stats.is_none(), "it holds up the database");

        drop(reading);
        // The disk of these tests renames no directory
        let err = fencing.await.unwrap().unwrap_err();
        assert!(matches!(err, ShardError::ChangeFailed { .. }), "{err}");
        lc.close().await;
    })
    .await;
}

/// A client that comes as a leader ends hears that the shard is fenced, whatever it asks, and goes elsewhere.
#[compio::test]
async fn the_clients_of_a_leader_that_ends_hear_that_it_does_not_lead() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let session = lc.create_session(60_000, b"").await.unwrap();
        let using = lc.db().await.unwrap();
        // It converts the database, which waits for whoever uses it
        let config = NewTermConfig {
            key_sorting: Some(Encoder::Natural),
            ..NewTermConfig::default()
        };
        let fencing = spawn({
            let lc = lc.clone();
            async move { lc.new_term(Some(2), Some(config)).await }
        });
        env.eventually(async || lc.reading().await.is_err()).await;
        let requests = stream::pending::<Result<_, ShardError>>();
        for refused in [
            lc.reading().await.map(drop),
            lc.sequence_updates(b"a").await.map(drop),
            // The term has none, which it doesn't say then
            lc.notifications(None).await.map(drop),
            lc.write(puts(vec![put("a", "a")])).await.map(drop),
            lc.write_stream(requests).await.map(drop),
            lc.create_session(60_000, b"").await.map(drop),
            lc.keep_alive(session).await,
            lc.close_session(session).await,
            lc.freeze(1, true).await.map(drop),
            lc.remove_observer(&CancellationToken::new(), 1, "f1", 1)
                .await,
            add_follower(&lc, 1, "f1", (INVALID_TERM, INVALID_OFFSET), None).await,
        ] {
            let (err, role) = (refused.unwrap_err(), Role::Fenced);
            assert!(
                matches!(err, ShardError::NotLeader { role: r } if r == role),
                "{err:?}"
            );
        }
        drop(using);
        let _ = fencing.await.unwrap();
        lc.close().await;
    })
    .await;
}

/// Whoever hears the answer of a change finds the shard in its next state, before any other task
/// runs.
#[compio::test]
async fn a_client_that_comes_right_after_the_answer_finds_the_next_role() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        assert!(matches!(poll_now(lc.reading()), Poll::Ready(Ok(_))));
        let written = poll_now(lc.write(puts(vec![put("a", "a")])));
        let Poll::Ready(Ok(answer)) = written else {
            panic!("{written:?}");
        };
        answer.await.unwrap();

        new_term(&lc, 2).await.unwrap();
        let refused = poll_now(lc.reading());
        let role = Role::Fenced;
        assert!(
            matches!(refused, Poll::Ready(Err(ShardError::NotLeader { role: r })) if r == role)
        );
        lc.close().await;
    })
    .await;
}

/// The caller of an election logs its failure. Once it is gone nobody hears of it, so the shard logs
/// it, as that would.
#[compio::test]
async fn the_failure_of_an_election_whose_caller_is_gone_is_logged() {
    let logs = CapturedLogs::new(tracing::Level::WARN);
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        env.replication_provider.manual_acks.set(true);
        let leadership = become_leader_request(2, 2, &[("f1", INVALID_TERM, INVALID_OFFSET)]);
        {
            let mut electing = pin!(become_leader_with(&lc, &leadership));
            assert!(poll_now(electing.as_mut()).is_pending());
            env.replication_provider.append("f1", 1).await;
        }
        // It ends without its caller, and before the next one
        become_leader(&lc, 1, 1, &[]).await.unwrap_err();
        assert_eq!(lc.settled_role().await, Role::Fenced);
        lc.close().await;
    })
    .await;
    let logged = logs.lines("BecomeLeader failed");
    assert_eq!(logged.len(), 1, "{logged:?}");
    let failure = format!("shard={SHARD} term=2 error=context canceled");
    assert!(logged[0].contains(&failure), "{logged:?}");
}

/// A shard that no call opened refuses the calls that only its leader takes, and doesn't open for
/// them.
#[compio::test]
async fn a_shard_that_no_call_opened_does_not_open_for_a_call_to_its_leader() {
    simulate(async |env| {
        let lc = env.shard();
        for refused in [
            add_follower(&lc, 1, "f1", (0, 0), None).await,
            lc.remove_observer(&CancellationToken::new(), 1, "f1", 2)
                .await,
            freeze(&lc, 1, true).await.map(drop),
        ] {
            let err = refused.unwrap_err();
            let role = Role::NotMember;
            assert!(
                matches!(err, ShardError::NotLeader { role: r } if r == role),
                "{err}"
            );
        }
        let err = lc.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        lc.close().await;
    })
    .await;
}

/// Each call that opens a shard hears why its files don't open, and the next one tries again.
#[compio::test]
async fn a_call_hears_why_the_files_of_the_shard_do_not_open() {
    simulate(async |env| {
        let (lc, blocked) = (env.shard(), block_log(&env));
        let stream = || LocalClient::open(1);
        let (_first, requests, replies) = stream();
        let replicated = lc.append_until_end(1, None, requests, replies).await;
        let (_second, requests, replies) = stream();
        let installed = lc.install_snapshot(1, None, requests, replies).await;
        for refused in [
            lc.open(None).await.map(drop),
            lc.new_term(Some(1), None).await.map(drop),
            lc.lead(become_leader_request(1, 1, &[])).await,
            lc.truncate(1, 0).await.map(drop),
            replicated,
            installed,
            lc.delete(1).await,
        ] {
            let err = refused.unwrap_err();
            assert!(matches!(err, ShardError::LogFailed(_)), "{err}");
        }
        std::fs::remove_file(blocked).unwrap();
        new_term(&lc, 1).await.unwrap();
        lc.close().await;
    })
    .await;
}

/// A shard that closes while its files open waits for them, whether they open or not, and the call
/// that opened it doesn't start.
#[compio::test]
async fn a_shard_closes_while_its_files_open() {
    let mut refused = 0;
    for (fails, turns) in [false, true]
        .iter()
        .flat_map(|&f| (0..8).map(move |t| (f, t)))
    {
        simulate(async |env| {
            if fails {
                block_log(&env);
            }
            let lc = env.shard();
            let opening = spawn({
                let lc = lc.clone();
                async move { lc.open(None).await }
            });
            for _ in 0..turns {
                yield_now().await;
            }
            let is_open = lc.inner.state.borrow().is_open();
            lc.close().await;
            match opening.await.unwrap() {
                Err(ShardError::Closed) => refused += 1,
                Err(_) => assert!(fails),
                Ok(_) => assert!(is_open, "it starts on a shard that closes"),
            }
        })
        .await;
    }
    assert!(refused > 0);
}

/// A change that panics, which ends the run of its slot, doesn't hold up the close of the shard:
/// the server waits for it.
#[compio::test]
async fn a_change_that_panics_does_not_hold_up_the_close() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        new_term(&lc, 2).await.unwrap();
        *env.replication_provider.truncate.borrow_mut() =
            Box::new(|_, _| panic!("the call to the follower"));
        let leadership = become_leader_request(2, 2, &[("f1", 0, 5)]);
        let err = become_leader_with(&lc, &leadership).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");

        // The files went with it: the shard says what it was, and takes no other change
        let status = lc.get_status().await.unwrap();
        assert_eq!((status.role, status.term), (Role::Fenced, 2));
        let err = new_term(&lc, 3).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let closed = oxia_rt::timeout(Duration::from_secs(10), lc.close()).await;
        closed.expect("it waits for the change");
    })
    .await;
}

/// A task of a state that panics takes what the state lent it, here the database: the shard doesn't
/// say that it closed its files, and nobody waits for ever.
#[compio::test]
async fn a_shard_whose_worker_panicked_does_not_say_that_it_closed() {
    simulate(async |env| {
        let logs = CapturedLogs::new(tracing::Level::INFO);
        let lc = env.leader(1).await;
        let mut written = pin!(lc.write(puts(vec![put("a", "a")])).await.unwrap());
        let waker = panicking_waker();
        let answered = written.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(answered.is_pending());
        env.eventually(async || lc.applied_offset().await == 0)
            .await;

        let closed = oxia_rt::timeout(Duration::from_secs(10), lc.close()).await;
        closed.expect("it waits for the task");
        assert!(logs.lines("Closed the shard").is_empty());
        lc.close().await;
    })
    .await;
}

/// The answer of a change that panics whoever hears it leaves the shard as the change did: the next one
/// has its turn, and the files close.
#[compio::test]
async fn an_answer_that_panics_does_not_hold_up_the_next_change() {
    simulate(async |env| {
        let logs = CapturedLogs::new(tracing::Level::INFO);
        let lc = env.leader(1).await;
        {
            let mut fencing = pin!(new_term(&lc, 2));
            let waker = panicking_waker();
            let answered = fencing.as_mut().poll(&mut Context::from_waker(&waker));
            assert!(answered.is_pending());
            env.eventually(async || lc.role() == Role::Fenced).await;
        }
        let fenced = oxia_rt::timeout(Duration::from_secs(10), new_term(&lc, 3)).await;
        assert_eq!(fenced.expect("the turn never ends").unwrap().term, 3);
        lc.close().await;
        assert_eq!(logs.lines("Closed the shard").len(), 1);
    })
    .await;
}

/// A new term that is repeated, as its answer was lost, fences the shard again, also from the stream that
/// its new leader opened since: the leader opens the next one.
#[compio::test]
async fn a_term_that_is_repeated_ends_the_stream_of_its_leader() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let (_leader, requests, replies) = LocalClient::open(1);
        let mut streaming = pin!(lc.append_until_end(1, None, requests, replies));
        assert!(poll_now(streaming.as_mut()).is_pending());
        assert_eq!(new_term(&lc, 1).await.unwrap().term, 1);
        let err = streaming.await.unwrap_err();
        assert!(matches!(err, ShardError::StreamEnded), "{err}");

        let (_leader, requests, replies) = LocalClient::open(1);
        let mut streaming = pin!(lc.append_until_end(1, None, requests, replies));
        assert!(poll_now(streaming.as_mut()).is_pending());
        assert_eq!(lc.settled_role().await, Role::Fenced);
        assert!(poll_now(streaming.as_mut()).is_pending());
        lc.close().await;
    })
    .await;
}

/// A truncation whose leader has gone has its turn all the same. If the stream of the next leader of the term
/// has begun by then, it is refused: it would cut what that one goes on from.
#[compio::test]
async fn a_truncation_whose_leader_is_gone_cuts_nothing_under_a_stream() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        let electing = elect(&env, &lc).await;
        let (_leader, requests, replies) = LocalClient::open(1);
        let mut streaming = pin!(lc.append_until_end(2, None, requests, replies));
        assert!(poll_now(streaming.as_mut()).is_pending());
        assert!(poll_now(pin!(lc.truncate(2, 0))).is_pending());
        commit(&env);
        electing.await.unwrap().unwrap();

        assert_eq!(lc.log().await.last_offset(), 1);
        assert!(poll_now(streaming.as_mut()).is_pending());
        lc.close().await;
        streaming.await.unwrap_err();
    })
    .await;
}

/// Puts a file where the directory of the log goes, which then doesn't open.
fn block_log(env: &Env) -> PathBuf {
    let shards = env.wal_dir.0.join(NAMESPACE);
    std::fs::create_dir_all(&shards).unwrap();
    let file = shards.join(format!("shard-{SHARD}"));
    std::fs::write(&file, b"").unwrap();
    file
}

/// A shard fenced in term 2, whose log ends with an entry of term 1 that no follower acknowledged.
pub(super) async fn uncommitted(env: &Env) -> Lc {
    let lc = env.open().await;
    new_term(&lc, 1).await.unwrap();
    become_leader(&lc, 1, 2, &[]).await.unwrap();
    let written = lc.write(puts(vec![put("a", "a")])).await.unwrap();
    new_term(&lc, 2).await.unwrap();
    let err = written.await.unwrap_err();
    assert!(
        matches!(err, ShardError::EntryNotApplied { offset: 0 }),
        "{err}"
    );
    lc
}

/// Has `lc`, which is [`uncommitted`], become the leader of term 2, which waits for the
/// acknowledgements of `f1`.
pub(super) async fn elect(env: &Env, lc: &Lc) -> JoinHandle<Result<(), ShardError>> {
    env.replication_provider.manual_acks.set(true);
    let electing = spawn({
        let lc = lc.clone();
        let leadership = become_leader_request(2, 2, &[("f1", INVALID_TERM, INVALID_OFFSET)]);
        async move { become_leader_with(&lc, &leadership).await }
    });
    // The entry of term 1, and the no-op of term 2, which commits it
    env.replication_provider.append("f1", 1).await;
    electing
}

/// The follower of the election acknowledges the entries.
pub(super) fn commit(env: &Env) {
    env.replication_provider.ack("f1", 0);
    env.replication_provider.ack("f1", 1);
}
