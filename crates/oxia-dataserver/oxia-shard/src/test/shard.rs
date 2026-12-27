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

//! The tests of the event loop of a shard: what waits and what doesn't, and how it ends.

use std::cell::{Cell, RefCell};
use std::pin::pin;
use std::task::{Context, Poll};
use std::time::Duration;

use buffa::EnumValue;
use oxia_db::tests::{CapturedLogs, get_value, poll_now, put, puts};
use oxia_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_metrics::{Unit, new_up_down_counter};
use oxia_rt::{JoinHandle, spawn, yield_now};

use super::*;

use crate::state::leader::tests::{
    Env, Lc, NAMESPACE, SHARD, add_follower, add_observer, become_leader, become_leader_request,
    become_leader_with, freeze, new_term, panicking_waker, read_all, simulate, write,
};
use crate::{
    Director, NewTermConfig, ShardControl, ShardDirector, ShardReplication, ShardSession,
    ShardStatus, ShardWriter,
};
use oxia_stream::LocalClient;

/// A new term after the one of an election ends it, as it waits for its followers, who may never
/// commit its entries. Go's waits for the election.
#[compio::test]
async fn a_later_term_ends_an_election_that_waits_for_its_followers() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        let electing = elect(&env, &lc).await;

        let fenced = new_term(&lc, 3).await.unwrap();
        assert_eq!(fenced.head_entry_id.term, 2, "the no-op of the election");
        let err = electing.await.unwrap().unwrap_err();
        assert!(matches!(err, ShardError::Cancelled), "{err}");
        assert_eq!(err.to_string(), "context canceled");
        assert_eq!(
            (lc.settled_role().await, lc.term().await),
            (Role::Fenced, 3)
        );
        assert_eq!(env.replication_provider.open.get(), 0);
        lc.close().await.unwrap();
    })
    .await;
}

/// A new term ends the wait for a follower that joins too. Until then, the clients of the leader
/// go on.
#[compio::test]
async fn a_later_term_ends_the_wait_for_a_new_follower() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        new_term(&lc, 2).await.unwrap();
        let leadership = become_leader_request(2, 3, &[("f1", 1, 0)]);
        become_leader_with(&lc, &leadership).await.unwrap();
        env.replication_provider.block_truncate.set(true);
        let adding = spawn({
            let lc = lc.clone();
            async move { add_follower(&lc, 2, "f2", (0, 5), None).await }
        });
        env.eventually(async || !env.replication_provider.truncates.borrow().is_empty())
            .await;

        write(&lc, "b").await.unwrap();
        assert_eq!(read_all(&lc, vec![get_value("b")]).await.unwrap().len(), 1);
        let session = lc.create_session(60_000, b"").await.unwrap();
        lc.keep_alive(session).await.unwrap();
        lc.close_session(session).await.unwrap();

        new_term(&lc, 3).await.unwrap();
        let err = adding.await.unwrap().unwrap_err();
        assert!(matches!(err, ShardError::Cancelled), "{err}");
        lc.close().await.unwrap();
    })
    .await;
}

/// A new term that isn't after the one of the change waits for it, as any other call.
#[compio::test]
async fn a_term_that_is_not_later_waits_for_the_change() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        let electing = elect(&env, &lc).await;
        let [same, earlier] = [2, 1].map(|term| {
            let lc = lc.clone();
            spawn(async move { new_term(&lc, term).await.unwrap_err() })
        });
        oxia_rt::sleep(Duration::from_millis(50)).await;

        commit(&env);
        electing.await.unwrap().unwrap();
        let (same, role) = (same.await.unwrap(), Role::Leader);
        assert!(
            matches!(same, ShardError::RoleInvalid { role: r } if r == role),
            "{same}"
        );
        let earlier = earlier.await.unwrap();
        assert!(
            matches!(
                earlier,
                ShardError::TermInvalid {
                    term: 1,
                    current: 2
                }
            ),
            "{earlier}"
        );
        assert_eq!(lc.settled_role().await, Role::Leader);
        lc.close().await.unwrap();
    })
    .await;
}

/// A later term goes ahead of the calls that wait, whatever they are: they are of an earlier term,
/// and hear so at once. The latest of two goes first.
#[compio::test]
async fn a_later_term_goes_ahead_of_the_calls_that_wait() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        let electing = elect(&env, &lc).await;
        // The leader of term 2 sends no chunk
        let (_leader, requests, replies) = LocalClient::open(1);
        let mut installing = Box::pin(lc.install_snapshot(NAMESPACE, 2, None, requests, replies));
        assert!(poll_now(installing.as_mut()).is_pending());
        let mut leading = Box::pin(become_leader(&lc, 2, 1, &[]));
        assert!(poll_now(leading.as_mut()).is_pending());
        let mut truncating = Box::pin(lc.truncate(NAMESPACE, 2, 0));
        assert!(poll_now(truncating.as_mut()).is_pending());
        let mut third = Box::pin(new_term(&lc, 3));
        assert!(poll_now(third.as_mut()).is_pending());

        assert_eq!(new_term(&lc, 4).await.unwrap().head_entry_id.term, 2);
        let err = electing.await.unwrap().unwrap_err();
        assert!(matches!(err, ShardError::Cancelled), "{err}");
        for (term, refused) in [
            (2, installing.await),
            (2, leading.await),
            (2, truncating.await.map(drop)),
            (3, third.await.map(drop)),
        ] {
            let err = refused.unwrap_err();
            let (of, now) = (term, 4);
            assert!(
                matches!(err, ShardError::TermInvalid { term: t, current: c } if (t, c) == (of, now)),
                "{err}"
            );
        }
        assert_eq!((lc.settled_role().await, lc.term().await), (Role::Fenced, 4));
        lc.close().await.unwrap();
    })
    .await;
}

/// A stream or a snapshot of a leader that doesn't say its term is of an earlier term than the one
/// that goes ahead of it: it ends, rather than take a place in the later term, whose leader could
/// then not truncate the log.
#[compio::test]
async fn a_later_term_ends_the_calls_without_a_term_that_it_overtakes() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        let electing = elect(&env, &lc).await;
        let (_deposed, requests, replies) = LocalClient::open(1);
        let mut streaming =
            pin!(lc.append_entries(NAMESPACE, INVALID_TERM, None, requests, replies));
        assert!(poll_now(streaming.as_mut()).is_pending());
        let (_deposed, requests, replies) = LocalClient::open(1);
        let mut installing =
            pin!(lc.install_snapshot(NAMESPACE, INVALID_TERM, None, requests, replies));
        assert!(poll_now(installing.as_mut()).is_pending());
        new_term(&lc, 3).await.unwrap();
        electing.await.unwrap().unwrap_err();
        for ended in [streaming.await, installing.await] {
            let err = ended.unwrap_err();
            assert!(matches!(err, ShardError::StreamEnded), "{err}");
        }
        lc.truncate(NAMESPACE, 3, 1).await.unwrap();
        lc.close().await.unwrap();
    })
    .await;
}

/// A change that the shard would refuse ends nothing, and goes ahead of nothing: a new term that
/// pins a feature that this binary doesn't support, and the deletion of an earlier term.
#[compio::test]
async fn a_call_that_would_be_refused_ends_nothing() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        let electing = elect(&env, &lc).await;
        let config = NewTermConfig {
            features: vec![EnumValue::from(999)],
            ..NewTermConfig::default()
        };
        let mut fencing = Box::pin(lc.new_term(NAMESPACE, Some(3), Some(config)));
        assert!(poll_now(fencing.as_mut()).is_pending());
        let mut deleting = Box::pin(lc.delete(NAMESPACE, 1));
        assert!(poll_now(deleting.as_mut()).is_pending());
        oxia_rt::sleep(Duration::from_millis(50)).await;

        commit(&env);
        electing.await.unwrap().unwrap();
        let err = fencing.await.unwrap_err();
        assert!(
            matches!(err, ShardError::TermFeaturesUnsupported { term: 3, .. }),
            "{err}"
        );
        let err = deleting.await.unwrap_err();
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
        assert_eq!(
            (lc.settled_role().await, lc.term().await),
            (Role::Leader, 2)
        );
        lc.close().await.unwrap();
    })
    .await;
}

/// The deletion of the shard ends a change that waits for another server.
#[compio::test]
async fn a_deletion_ends_a_change_that_waits_for_another_server() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        let electing = elect(&env, &lc).await;
        lc.delete(NAMESPACE, 2).await.unwrap();
        let err = electing.await.unwrap().unwrap_err();
        assert!(matches!(err, ShardError::Cancelled), "{err}");
        let err = lc.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
}

/// The calls that wait for a change start in the order in which they came, and each finds the
/// shard as those before it left it.
#[compio::test]
async fn the_calls_that_wait_start_in_their_order() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        let electing = elect(&env, &lc).await;
        let ended = Rc::new(RefCell::new(Vec::new()));
        let calls: Vec<_> = (0..5)
            .map(|call| {
                let (lc, ended) = (lc.clone(), Rc::clone(&ended));
                spawn(async move {
                    let role = match call {
                        1 => {
                            freeze(&lc, 2, true).await.unwrap();
                            None
                        }
                        // The leader of another member, of the same term
                        3 => {
                            lc.truncate(NAMESPACE, 2, 1).await.unwrap();
                            None
                        }
                        _ => Some(lc.settled_role().await),
                    };
                    ended.borrow_mut().push((call, role));
                })
            })
            .collect();
        oxia_rt::sleep(Duration::from_millis(50)).await;
        assert!(ended.borrow().is_empty(), "{ended:?}");

        commit(&env);
        electing.await.unwrap().unwrap();
        for call in calls {
            call.await.unwrap();
        }
        let expected = [
            (0, Some(Role::Leader)),
            (1, None),
            (2, Some(Role::Leader)),
            (3, None),
            (4, Some(Role::Follower)),
        ];
        assert_eq!(*ended.borrow(), expected);
        lc.close().await.unwrap();
    })
    .await;
}

/// An install that starts with the next one of its leader behind it ends at once: they waited
/// together, and the leader gave up on the first, which would wait for ever for its chunk.
#[compio::test]
async fn an_install_ends_for_the_next_one_that_waits_already() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        let electing = elect(&env, &lc).await;
        let (_dead, requests, replies) = LocalClient::open(1);
        let mut first = pin!(lc.install_snapshot(NAMESPACE, 2, None, requests, replies));
        assert!(poll_now(first.as_mut()).is_pending());
        let (last, requests, replies) = LocalClient::open(1);
        let mut second = pin!(lc.install_snapshot(NAMESPACE, 2, None, requests, replies));
        assert!(poll_now(second.as_mut()).is_pending());
        commit(&env);
        electing.await.unwrap().unwrap();

        let err = first.await.unwrap_err();
        assert!(matches!(err, ShardError::ChangeFailed { .. }), "{err}");
        // The leader ends the stream of the second without a chunk
        last.finish().await;
        second.await.unwrap();
        lc.close().await.unwrap();
    })
    .await;
}

/// The messages that wait while the files of the shard open aren't lost if those don't: each tries
/// again.
#[compio::test]
async fn the_calls_that_wait_for_files_that_do_not_open_try_again() {
    simulate(async |env| {
        let lc = env.shard();
        let mut leading = pin!(lc.become_leader("../escaped", become_leader_request(1, 1, &[])));
        assert!(poll_now(leading.as_mut()).is_pending());
        let mut truncating = pin!(lc.truncate(NAMESPACE, 1, 0));
        assert!(poll_now(truncating.as_mut()).is_pending());
        let err = leading.await.unwrap_err();
        assert!(err.to_string().contains("invalid path"), "{err}");
        let err = truncating.await.unwrap_err();
        let role = Role::NotMember;
        assert!(
            matches!(err, ShardError::RoleInvalid { role: r } if r == role),
            "{err}"
        );
        lc.close().await.unwrap();
    })
    .await;
}

/// A change goes on to its end without its caller, and so does one that waits for its turn.
#[compio::test]
async fn a_change_goes_on_without_its_caller() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        for term in [2, 3] {
            // The caller asks, and goes away
            assert!(poll_now(new_term(&lc, term)).is_pending());
        }
        assert_eq!(
            (lc.settled_role().await, lc.term().await),
            (Role::Fenced, 3)
        );

        // This one has started, and waits for a client that reads
        become_leader(&lc, 3, 1, &[]).await.unwrap();
        let reading = lc.reading().await.unwrap();
        let mut deleting = Box::pin(lc.delete(NAMESPACE, 3));
        while lc.reading().await.is_ok() {
            assert!(poll_now(deleting.as_mut()).is_pending());
            yield_now().await;
        }
        drop(deleting);
        drop(reading);
        let err = lc.truncate(NAMESPACE, 3, 0).await.unwrap_err();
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
                lc.truncate(NAMESPACE, 1, 0).await.map(drop),
                freeze(&lc, 1, true).await.map(drop),
                lc.remove_observer(3, "observer", 1).await,
                lc.delete(NAMESPACE, 1).await,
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
            assert!(calls > 7, "{calls}");
        };
        tokio::join!(changes, clients);
        write(&lc, "b").await.unwrap();
        lc.close().await.unwrap();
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

        lc.close().await.unwrap();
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
            async move { lc.new_term(NAMESPACE, Some(2), Some(config)).await }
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
        lc.close().await.unwrap();
    })
    .await;
}

/// Whoever hears the answer of a change finds the shard in its next role, before any other task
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
        lc.close().await.unwrap();
    })
    .await;
}

/// The caller of a change logs its failure. Once they are gone nobody hears of it, so the shard logs
/// it, as they would.
#[compio::test]
async fn the_failure_of_a_change_whose_caller_is_gone_is_logged() {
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
        lc.close().await.unwrap();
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
            lc.remove_observer(1, "f1", 2).await,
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
        lc.close().await.unwrap();
    })
    .await;
}

/// Each call that opens a shard hears why its files don't open, and the next one tries again.
#[compio::test]
async fn a_call_hears_why_the_files_of_the_shard_do_not_open() {
    simulate(async |env| {
        let (lc, namespace) = (env.shard(), "../escaped");
        let stream = || LocalClient::open(1);
        let (_first, requests, replies) = stream();
        let replicated = lc.append_entries(namespace, 1, None, requests, replies);
        let replicated = replicated.await;
        let (_second, requests, replies) = stream();
        let installed = lc.install_snapshot(namespace, 1, None, requests, replies);
        let installed = installed.await;
        for refused in [
            lc.open(namespace, None).await.map(drop),
            lc.new_term(namespace, Some(1), None).await.map(drop),
            lc.become_leader(namespace, become_leader_request(1, 1, &[]))
                .await,
            lc.truncate(namespace, 1, 0).await.map(drop),
            replicated,
            installed,
            lc.delete(namespace, 1).await,
        ] {
            let err = refused.unwrap_err();
            assert!(err.to_string().contains("invalid path"), "{err}");
        }
        new_term(&lc, 1).await.unwrap();
        lc.close().await.unwrap();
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
                // A file where the directory of the log goes
                let shards = env.wal_dir.0.join(NAMESPACE);
                std::fs::create_dir_all(&shards).unwrap();
                std::fs::write(shards.join(format!("shard-{SHARD}")), b"").unwrap();
            }
            let lc = env.shard();
            let opening = spawn({
                let lc = lc.clone();
                async move { lc.open(NAMESPACE, None).await }
            });
            for _ in 0..turns {
                yield_now().await;
            }
            lc.close().await.unwrap();
            match opening.await.unwrap() {
                Err(ShardError::Closed) => refused += 1,
                opened => assert_eq!(opened.is_err(), fails, "{opened:?}"),
            }
        })
        .await;
    }
    assert!(refused > 0);
}

/// A director that is dropped without a close, as when its server fails to start, ends its shards: they
/// refuse their calls at once, count no more as leaders, and close their files. A handle that is dropped
/// ends nothing, and one that is still held keeps nothing open.
#[compio::test]
async fn a_shard_closes_as_its_director_is_dropped() {
    simulate(async |env| {
        let leaders = LeaderCount::default();
        let director = Director::new(env.config(), leaders.clone());
        let lc = director.get_or_create(SHARD).unwrap();
        lc.open(NAMESPACE, Some(Encoder::Hierarchical))
            .await
            .unwrap();
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let db = lc.db().await.unwrap().downgrade();
        drop(lc);
        let lc = director.get(SHARD, Some(Role::Leader)).unwrap();
        write(&lc, "a").await.unwrap();
        assert_eq!(leaders.get(), 1);

        drop(director);
        assert_eq!(leaders.get(), 0);
        let err = write(&lc, "b").await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        env.eventually(async || db.upgrade().is_none()).await;
        lc.close().await.unwrap();

        let lc = env.open().await;
        assert_eq!((lc.term().await, lc.applied_offset().await), (1, 0));
        lc.close().await.unwrap();
    })
    .await;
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

        // The files went with it
        let err = lc.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        let closed = oxia_rt::timeout(Duration::from_secs(10), lc.close()).await;
        closed.expect("it waits for the change").unwrap();
    })
    .await;
}

/// A task of a role that panics takes what the role lent it, here the database: the shard doesn't
/// say that it closed its files.
#[compio::test]
async fn a_shard_whose_replica_panicked_fails_to_close() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let mut written = pin!(lc.write(puts(vec![put("a", "a")])).await.unwrap());
        let waker = panicking_waker();
        let answered = written.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(answered.is_pending());
        env.eventually(async || lc.applied_offset().await == 0)
            .await;

        let closed = oxia_rt::timeout(Duration::from_secs(10), lc.close()).await;
        let err = closed.expect("it waits for the task").unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        lc.close().await.unwrap();
    })
    .await;
}

/// A loop that panics doesn't say that it closed the files: the first close says so, and none waits
/// for ever.
#[compio::test]
async fn a_shard_whose_event_loop_panicked_fails_to_close() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let mut fencing = pin!(new_term(&lc, 2));
        let waker = panicking_waker();
        let answered = fencing.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(answered.is_pending());
        // The loop gives the answer, which wakes the one who waits for it, and it lets go of the shard
        env.eventually(async || Rc::strong_count(&lc.inner) == 1)
            .await;

        let closed = oxia_rt::timeout(Duration::from_secs(10), lc.close()).await;
        let err = closed.expect("it waits for the loop").unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        lc.close().await.unwrap();
    })
    .await;
}

/// Every shard of a server has the future of its event loop, all the time: those of the changes, that of
/// its close, and what the shard has in its role, are apart.
#[compio::test]
async fn the_future_of_the_event_loop_is_small() {
    simulate(async |env| {
        let lc = env.shard();
        let (_control, of_control) = unbounded_channel();
        let (_replication, of_replication) = unbounded_channel();
        let waiting = Waiting::new(of_control, of_replication);
        let count = Rc::new(new_up_down_counter("unused", "", Unit::NONE, &[]));
        let size = size_of_val(&lc.clone().run_event_loop(waiting, Rc::clone(&count), count));
        assert!(size <= 512, "{size}");
    })
    .await;
}

/// A shard fenced in term 2, whose log ends with an entry of term 1 that no follower acknowledged.
async fn uncommitted(env: &Env) -> Lc {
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
async fn elect(env: &Env, lc: &Lc) -> JoinHandle<Result<(), ShardError>> {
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
fn commit(env: &Env) {
    env.replication_provider.ack("f1", 0);
    env.replication_provider.ack("f1", 1);
}
