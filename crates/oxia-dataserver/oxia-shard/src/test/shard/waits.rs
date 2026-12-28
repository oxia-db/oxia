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
use oxia_db::tests::{get_value, poll_now};
use oxia_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_rt::{spawn, yield_now};

use crate::shard::*;

use crate::state::leader::tests::{
    add_follower, become_leader_request, become_leader_with, new_term, read_all, simulate, write,
};
use crate::{ShardControl, ShardReplication, ShardSession};
use oxia_stream::LocalClient;

use super::changes::{commit, elect, uncommitted};

/// A later term has its turn once the call of the election before it ends, as in Go: the coordinator gives up
/// on that call.
#[compio::test]
async fn a_later_term_waits_for_an_election_until_its_caller_is_gone() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        env.replication_provider.manual_acks.set(true);
        let leadership = become_leader_request(2, 2, &[("f1", INVALID_TERM, INVALID_OFFSET)]);
        let ctx = CancellationToken::new();
        let mut electing = pin!(lc.become_leader(&ctx, leadership));
        assert!(poll_now(electing.as_mut()).is_pending());
        env.replication_provider.append("f1", 1).await;
        let mut fencing = pin!(new_term(&lc, 3));
        let fenced = oxia_rt::timeout(Duration::from_millis(50), fencing.as_mut()).await;
        fenced.expect_err("it cuts the election");
        // The others still see the shard, as it was
        let status = lc.get_status().await.unwrap();
        assert_eq!((status.role, status.term), (Role::Fenced, 2));

        ctx.cancel();
        let fenced = fencing.await.unwrap();
        assert_eq!(fenced.head_entry_id.term, 2, "the no-op of the election");
        let err = electing.await.unwrap_err();
        assert!(matches!(err, ShardError::Cancelled), "{err}");
        assert_eq!(err.to_string(), "context canceled");
        assert_eq!(
            (lc.settled_role().await, lc.term().await),
            (Role::Fenced, 3)
        );
        assert_eq!(env.replication_provider.open.get(), 0);
        lc.close().await;
    })
    .await;
}

/// A new term ends the wait for a follower that joins, which is no change of the shard. Until then, the clients of the leader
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
