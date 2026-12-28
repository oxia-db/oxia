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

use buffa::EnumValue;
use oxia_async::CancellationToken;
use oxia_ds_db::tests::{CapturedLogs, get_value, poll_now};
use oxia_ds_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_rt::{JoinHandle, spawn, yield_now};

use crate::shard::*;

use crate::state::leader::tests::{
    Env, Lc, add_follower, become_leader_request, become_leader_with, new_term, read_all, simulate,
    write,
};
use crate::{NewTermConfig, ShardControl, ShardReplication, ShardSession};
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
    let lc = uncommitted(env).await;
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

/// Waits for `call`, which must not wait for an election.
async fn at_once<T>(call: impl Future<Output = T>) -> T {
    let ended = oxia_rt::timeout(Duration::from_secs(5), call).await;
    ended.expect("it waits for the election")
}

async fn assert_ended(electing: JoinHandle<Result<(), ShardError>>) {
    let err = at_once(electing).await.unwrap().unwrap_err();
    assert!(matches!(err, ShardError::Cancelled), "{err}");
    assert_eq!(err.to_string(), "context canceled");
}

/// A later term ends an election, whatever that waits for, and so does the next term, without a number. The
/// shard goes on from there with all of its entries, and nothing of the election stays. Its caller hears why, so the
/// shard doesn't log it.
#[compio::test]
async fn a_later_term_ends_an_election() {
    let logs = CapturedLogs::new(tracing::Level::WARN);
    for waits in [Waits::Truncation, Waits::Acks] {
        for term in [Some(3), None] {
            simulate(async |env| {
                let (lc, electing, caller) = electing(&env, waits).await;
                let status = lc.get_status().await.unwrap();
                assert_eq!((status.role, status.term), (Role::Fenced, 2));

                let fenced = at_once(lc.new_term(term, None)).await.unwrap();
                assert_eq!(fenced.term, 3, "{waits:?}");
                let head = fenced.head_entry_id;
                match waits {
                    Waits::Truncation => assert_eq!((head.term, head.offset), (1, 0)),
                    // The no-op of the election
                    Waits::Acks => assert_eq!((head.term, head.offset), (2, 1)),
                }
                assert_ended(electing).await;
                assert!(!caller.is_cancelled());
                assert_eq!(env.replication_provider.open.get(), 0);
                assert_eq!(
                    (lc.settled_role().await, lc.term().await),
                    (Role::Fenced, 3)
                );
                lc.close().await;
            })
            .await;
        }
    }
    assert!(logs.lines("BecomeLeader failed").is_empty());
}

/// So does one that comes while the election still opens the files, as after a start of the server.
#[compio::test]
async fn a_later_term_ends_an_election_that_opens_the_files() {
    simulate(async |env| {
        uncommitted(&env).await.close().await;
        env.replication_provider.manual_acks.set(true);
        let lc = env.shard();
        let electing = spawn({
            let lc = lc.clone();
            let leadership = become_leader_request(2, 2, &[("f1", INVALID_TERM, INVALID_OFFSET)]);
            async move { become_leader_with(&lc, &leadership).await }
        });
        for _ in 0..3 {
            yield_now().await;
        }
        assert!(lc.inner.state.borrow().is_none(), "the files are open");

        assert_eq!(at_once(new_term(&lc, 3)).await.unwrap().term, 3);
        assert_ended(electing).await;
        lc.close().await;
    })
    .await;
}

/// So does the deletion of a later term.
#[compio::test]
async fn a_deletion_of_a_later_term_ends_an_election() {
    for waits in [Waits::Truncation, Waits::Acks] {
        simulate(async |env| {
            let (lc, electing, _caller) = electing(&env, waits).await;
            at_once(lc.delete(3)).await.unwrap();
            assert_ended(electing).await;
            assert_eq!(env.replication_provider.open.get(), 0);
            assert_eq!(env.open().await.term().await, INVALID_TERM);
        })
        .await;
    }
}

/// A call that the shard would refuse, or that isn't of a later term, leaves an election running, and waits for
/// it: a later term that pins a feature that this binary doesn't support, and the same term.
#[compio::test]
async fn an_election_goes_on_beside_a_call_that_is_not_of_a_later_term() {
    simulate(async |env| {
        let (lc, electing, _caller) = electing(&env, Waits::Acks).await;
        let config = NewTermConfig {
            features: vec![EnumValue::from(999)],
            ..NewTermConfig::default()
        };
        let mut unsupported = pin!(lc.new_term(Some(3), Some(config)));
        let mut same = pin!(new_term(&lc, 2));
        let mut deleting = pin!(lc.delete(1));
        let calls =
            async { tokio::join!(biased; unsupported.as_mut(), same.as_mut(), deleting.as_mut()) };
        let ended = oxia_rt::timeout(Duration::from_millis(50), calls).await;
        ended.expect_err("they don't wait for the election");

        commit(&env);
        electing.await.unwrap().unwrap();
        assert_eq!(lc.settled_role().await, Role::Leader);
        lc.close().await;
    })
    .await;
}

/// An election that wins as the later term comes leads for a moment at most.
#[compio::test]
async fn a_later_term_fences_a_shard_that_has_just_won() {
    let mut won = 0;
    for turns in 0..30 {
        simulate(async |env| {
            let (lc, electing, _caller) = electing(&env, Waits::Acks).await;
            commit(&env);
            for _ in 0..turns {
                yield_now().await;
            }
            assert_eq!(at_once(new_term(&lc, 3)).await.unwrap().term, 3);
            match electing.await.unwrap() {
                Ok(()) => won += 1,
                Err(err) => assert!(matches!(err, ShardError::Cancelled), "{turns}: {err}"),
            }
            assert_eq!(lc.settled_role().await, Role::Fenced);
            assert_eq!(env.replication_provider.open.get(), 0);
            lc.close().await;
        })
        .await;
    }
    assert!(won > 0, "none has won");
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

/// A stream or a snapshot of a leader that doesn't say its term, and that waits as this member becomes a
/// leader, or gets a later term, is of an earlier leader: it ends, rather than take a place in the later term,
/// whose leader could then not truncate the log.
#[compio::test]
async fn a_change_of_the_leader_ends_the_calls_without_a_term_that_wait() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        let electing = elect(&env, &lc).await;
        let (_deposed, requests, replies) = LocalClient::open(1);
        let mut streaming = pin!(lc.append_until_end(INVALID_TERM, None, requests, replies));
        assert!(poll_now(streaming.as_mut()).is_pending());
        let (_deposed, requests, replies) = LocalClient::open(1);
        let mut installing = pin!(lc.install_snapshot(INVALID_TERM, None, requests, replies));
        assert!(poll_now(installing.as_mut()).is_pending());
        oxia_rt::sleep(Duration::from_millis(10)).await;
        commit(&env);
        electing.await.unwrap().unwrap();
        for ended in [streaming.await, installing.await] {
            let err = ended.unwrap_err();
            assert!(matches!(err, ShardError::StreamEnded), "{err}");
        }
        assert_eq!(lc.settled_role().await, Role::Leader);

        let mut fencing = pin!(new_term(&lc, 3));
        assert!(poll_now(fencing.as_mut()).is_pending());
        let (_deposed, requests, replies) = LocalClient::open(1);
        let streaming = lc.append_until_end(INVALID_TERM, None, requests, replies);
        let (_deposed, requests, replies) = LocalClient::open(1);
        let installing = lc.install_snapshot(INVALID_TERM, None, requests, replies);
        let (streamed, installed, fenced) = tokio::join!(streaming, installing, fencing);
        fenced.unwrap();
        for ended in [streamed, installed] {
            let err = ended.unwrap_err();
            assert!(matches!(err, ShardError::StreamEnded), "{err}");
        }
        lc.truncate(3, 1).await.unwrap();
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
        let mut first = pin!(lc.install_snapshot(1, None, requests, replies));
        assert!(poll_now(first.as_mut()).is_pending());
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
        assert!(poll_now(first.as_mut()).is_pending());

        lc.close().await;
        let err = first.await.unwrap_err();
        assert!(matches!(err, ShardError::ChangeFailed { .. }), "{err}");
    })
    .await;
}
