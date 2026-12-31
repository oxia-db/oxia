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

//! The tests of what waits for another server, and what that holds up.

use std::pin::pin;
use std::time::Duration;

use oxia_async::CancellationToken;
use oxia_ds_db::tests::{get_value, poll_now};
use oxia_ds_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_rt::{JoinHandle, spawn, yield_now};

use crate::shard::*;
use crate::tests::called;

use crate::state::leader::become_leader;
use crate::state::leader::tests::{
    Env, Lc, NAMESPACE, SHARD, add_follower, become_leader_request, become_leader_with, new_term,
    read_all, simulate, write,
};
use crate::{Director, ShardControl, ShardDirector, ShardReplication, ShardSession};
use oxia_stream::LocalClient;

use super::changes::{commit, elect, uncommitted};

/// What an election waits for from its follower.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Waits {
    /// The answer to its truncation.
    Truncation,
    /// The acks of the entries that it commits.
    Acks,
}

/// A shard fenced in term 2, its election, which waits as `waits` says, and the context of the caller, who
/// stays.
async fn electing(
    env: &Env,
    waits: Waits,
) -> (Lc, JoinHandle<Result<(), ShardError>>, CancellationToken) {
    elect_on(env, uncommitted(env).await, waits).await
}

/// As [`electing`], of `lc`, which is [`uncommitted`].
async fn elect_on(
    env: &Env,
    lc: Lc,
    waits: Waits,
) -> (Lc, JoinHandle<Result<(), ShardError>>, CancellationToken) {
    let provider = &env.replication_provider;
    provider.manual_acks.set(true);
    provider.block_truncate.set(waits == Waits::Truncation);
    let head = match waits {
        Waits::Truncation => (1, 5),
        Waits::Acks => (INVALID_TERM, INVALID_OFFSET),
    };
    let leadership = become_leader_request(2, 2, &[("f1", head.0, head.1)]);
    let caller = CancellationToken::new();
    let electing = spawn({
        let (lc, caller) = (lc.clone(), caller.clone());
        async move { lc.become_leader(&caller, leadership).await }
    });
    match waits {
        Waits::Truncation => {
            env.eventually(async || provider.truncates.borrow().len() == 1)
                .await;
        }
        Waits::Acks => drop(provider.append("f1", 1).await),
    }
    (lc, electing, caller)
}

/// A later term, or a deletion, waits for an election until the caller of that is gone. It goes on from there
/// with all of the entries of the shard, and nothing of the election stays.
#[compio::test]
async fn a_later_term_waits_for_an_election_until_its_caller_is_gone() {
    for waits in [Waits::Truncation, Waits::Acks] {
        simulate(async |env| {
            let (lc, electing, caller) = electing(&env, waits).await;
            let mut fencing = called(&lc, async |lc| new_term(lc, 3).await);
            let mut deleting = called(&lc, async |lc| lc.delete(3).await);
            let both = async { tokio::join!(biased; &mut fencing, &mut deleting) };
            let ended = oxia_rt::timeout(Duration::from_millis(50), both).await;
            ended.expect_err("they don't wait for the election");
            // The others still see the shard, as it was
            let status = lc.get_status().await.unwrap();
            assert_eq!((status.role, status.term), (Role::Fenced, 2));

            caller.cancel();
            let fenced = fencing.await.unwrap();
            let head = fenced.head_entry_id;
            match waits {
                Waits::Truncation => assert_eq!((head.term, head.offset), (1, 0)),
                // The no-op of the election
                Waits::Acks => assert_eq!((head.term, head.offset), (2, 1)),
            }
            let err = electing.await.unwrap().unwrap_err();
            assert_eq!(err.to_string(), "context canceled");
            assert_eq!(env.replication_provider.open.get(), 0);
            deleting.await.unwrap();
            assert_eq!(env.open().await.term().await, INVALID_TERM);
        })
        .await;
    }
}

/// The close of a shard, by itself or by its director, ends an election whose follower never answers, though
/// its caller is still there. The changes that wait behind it hear that the shard is closed.
#[compio::test]
async fn a_close_ends_an_election_and_the_changes_behind_it() {
    for waits in [Waits::Truncation, Waits::Acks] {
        for by_director in [false, true] {
            simulate(async |env| {
                let director = Director::new(env.config());
                director.assign(SHARD);
                if by_director {
                    uncommitted(&env).await.close().await;
                }
                let (lc, electing, _caller) = if by_director {
                    let lc = director.get_or_create(SHARD, NAMESPACE).unwrap();
                    elect_on(&env, lc, waits).await
                } else {
                    electing(&env, waits).await
                };
                let mut fencing = called(&lc, async |lc| new_term(lc, 3).await);
                let mut deleting = called(&lc, async |lc| lc.delete(3).await);
                assert!(poll_now(&mut fencing).is_pending());
                assert!(poll_now(&mut deleting).is_pending());

                let closing = async {
                    if by_director {
                        director.close().await;
                    } else {
                        lc.close().await;
                    }
                };
                let closed = oxia_rt::timeout(Duration::from_secs(5), closing).await;
                closed.expect("it waits for the follower");
                for err in [
                    electing.await.unwrap().unwrap_err(),
                    fencing.await.unwrap_err(),
                    deleting.await.unwrap_err(),
                ] {
                    assert!(matches!(err, ShardError::Closed), "{waits:?}: {err}");
                }
                assert_eq!(env.replication_provider.open.get(), 0);
            })
            .await;
        }
    }
}

/// A new term ends the wait for a follower that joins, which is no change of the shard. Until then, the clients
/// of the leader go on.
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
        lc.close().await;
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
        lc.close().await;
    })
    .await;
}

/// A snapshot whose leader sends no chunk, as it may be gone, holds up nothing: not the status, nor a
/// change of the shard, nor the next one.
#[compio::test]
async fn a_snapshot_that_never_comes_holds_up_no_change() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let (_dead, requests, replies) = LocalClient::open(1);
        let mut first = called(&lc, async move |lc| {
            lc.install_snapshot(1, None, requests, replies).await
        });
        assert!(poll_now(&mut first).is_pending());
        yield_now().await;

        let others = async {
            let (last, requests, replies) = LocalClient::open(1);
            // The leader ends the stream of the second without a chunk
            last.finish().await;
            let second = lc.install_snapshot(1, None, requests, replies);
            second.await.unwrap();
            lc.truncate(1, INVALID_OFFSET).await.unwrap();
            assert_eq!(new_term(&lc, 2).await.unwrap().term, 2);
        };
        let others = oxia_rt::timeout(Duration::from_secs(10), others).await;
        others.expect("they wait for the first");
        assert!(poll_now(&mut first).is_pending());

        lc.close().await;
        let err = first.await.unwrap_err();
        assert!(matches!(err, ShardError::ChangeFailed { .. }), "{err}");
    })
    .await;
}

/// An election whose caller goes away while it waits behind another change doesn't start: a leader would step
/// down for nobody. The shard goes on as it was, fenced, or with the leader of the term before.
#[compio::test]
async fn an_election_whose_caller_is_gone_before_its_turn_does_not_start() {
    for leads in [false, true] {
        simulate(async |env| {
            let lc = env.open().await;
            new_term(&lc, 1).await.unwrap();
            if leads {
                let leadership = become_leader_request(1, 1, &[]);
                become_leader_with(&lc, &leadership).await.unwrap();
            }
            let role = lc.role();
            let before_it = lc.inner.control.lock().await;
            let caller = CancellationToken::new();
            let mut electing = pin!(lc.become_leader(&caller, become_leader_request(1, 1, &[])));
            assert!(poll_now(electing.as_mut()).is_pending());
            caller.cancel();
            drop(before_it);
            let err = electing.await.unwrap_err();
            assert!(matches!(err, ShardError::Cancelled), "{err}");
            assert_eq!(lc.role(), role);
            if leads {
                write(&lc, "a").await.unwrap();
            }
            lc.close().await;
        })
        .await;
    }
}

/// One whose caller goes away once it has started, before it proposes anything, leaves the shard fenced with all
/// its entries.
#[compio::test]
async fn an_election_whose_caller_is_gone_before_it_commits_leaves_the_shard_as_it_was() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        {
            // As the election does once it has its turn
            let _control = lc.inner.control.lock().await;
            let storage = lc.state(None).await.unwrap().close().await.unwrap();
            let caller = CancellationToken::new();
            caller.cancel();
            let leadership = become_leader_request(2, 1, &[]);
            let elected = become_leader(&caller, &lc.inner.context, storage, &leadership, None);
            let (next, elected) = elected.await.ok().unwrap();
            lc.change_state(next);
            let err = elected.unwrap_err();
            assert!(matches!(err, ShardError::Cancelled), "{err}");
        }
        assert_eq!(lc.role(), Role::Fenced);
        let head = new_term(&lc, 3).await.unwrap().head_entry_id;
        assert_eq!((head.term, head.offset), (1, 0));
        lc.close().await;
    })
    .await;
}
