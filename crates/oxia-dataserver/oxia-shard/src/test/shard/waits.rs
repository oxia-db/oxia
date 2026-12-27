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

//! The tests of what ends the wait of a change for another server, and what doesn't.

use std::pin::pin;
use std::time::Duration;

use buffa::EnumValue;
use oxia_db::INVALID_TERM;
use oxia_db::tests::{get_value, poll_now};
use oxia_rt::{spawn, yield_now};

use crate::shard::*;

use crate::state::leader::tests::{
    add_follower, become_leader, become_leader_request, become_leader_with, new_term, read_all,
    simulate, write,
};
use crate::{NewTermConfig, ShardControl, ShardReplication, ShardSession};
use oxia_stream::LocalClient;

use super::changes::{commit, elect, uncommitted};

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
        lc.close().await;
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

/// A later term ends what the calls before it wait for another server for, whether they have started or
/// not. The others have their turn, as in Go, and so has each of two new terms.
#[compio::test]
async fn a_later_term_ends_the_waits_of_the_calls_before_it() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        let electing = elect(&env, &lc).await;
        // The leader of term 2 sends no chunk
        let (_leader, requests, replies) = LocalClient::open(1);
        let mut installing = Box::pin(lc.install_snapshot(2, None, requests, replies));
        assert!(poll_now(installing.as_mut()).is_pending());
        let mut leading = Box::pin(become_leader(&lc, 2, 1, &[]));
        assert!(poll_now(leading.as_mut()).is_pending());
        let mut truncating = Box::pin(lc.truncate(2, 0));
        assert!(poll_now(truncating.as_mut()).is_pending());
        let mut third = Box::pin(new_term(&lc, 3));
        assert!(poll_now(third.as_mut()).is_pending());

        // Each waits for its turn in its own call
        let (installed, led, truncated, third, fourth) =
            tokio::join!(installing, leading, truncating, third, new_term(&lc, 4));
        let err = electing.await.unwrap().unwrap_err();
        assert!(matches!(err, ShardError::Cancelled), "{err}");
        let err = installed.unwrap_err();
        assert!(matches!(err, ShardError::ChangeFailed { .. }), "{err}");
        let err = led.unwrap_err();
        assert!(matches!(err, ShardError::Cancelled), "{err}");
        assert_eq!(truncated.unwrap(), 0);
        assert_eq!((third.unwrap().term, fourth.unwrap().term), (3, 4));
        assert_eq!(
            (lc.settled_role().await, lc.term().await),
            (Role::Fenced, 4)
        );
        lc.close().await;
    })
    .await;
}

/// A stream or a snapshot of a leader that doesn't say its term is of an earlier term than the one
/// that comes before its turn: it ends, rather than take a place in the later term, whose leader could
/// then not truncate the log. One that has its turn before that term ends with the fence.
#[compio::test]
async fn a_later_term_ends_the_calls_without_a_term_around_it() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        let electing = elect(&env, &lc).await;
        let (_deposed, requests, replies) = LocalClient::open(1);
        let mut streaming = pin!(lc.append_entries(INVALID_TERM, None, requests, replies));
        assert!(poll_now(streaming.as_mut()).is_pending());
        let (_deposed, requests, replies) = LocalClient::open(1);
        let mut installing = pin!(lc.install_snapshot(INVALID_TERM, None, requests, replies));
        assert!(poll_now(installing.as_mut()).is_pending());
        let mut fencing = pin!(new_term(&lc, 3));
        assert!(poll_now(fencing.as_mut()).is_pending());
        let (_deposed, requests, replies) = LocalClient::open(1);
        let late_stream = lc.append_entries(INVALID_TERM, None, requests, replies);
        let (_deposed, requests, replies) = LocalClient::open(1);
        let late_install = lc.install_snapshot(INVALID_TERM, None, requests, replies);
        let (streamed, installed, fenced, late_stream, late_install) =
            tokio::join!(streaming, installing, fencing, late_stream, late_install);

        fenced.unwrap();
        electing.await.unwrap().unwrap_err();
        let err = installed.unwrap_err();
        assert!(matches!(err, ShardError::ChangeFailed { .. }), "{err}");
        for ended in [streamed, late_stream, late_install] {
            let err = ended.unwrap_err();
            assert!(matches!(err, ShardError::StreamEnded), "{err}");
        }
        lc.truncate(3, 1).await.unwrap();
        lc.close().await;
    })
    .await;
}

/// A change that the shard would refuse ends nothing: a new term that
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
        let mut fencing = Box::pin(lc.new_term(Some(3), Some(config)));
        assert!(poll_now(fencing.as_mut()).is_pending());
        let mut deleting = Box::pin(lc.delete(1));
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
        lc.close().await;
    })
    .await;
}

/// The deletion of the shard ends a change that waits for another server.
#[compio::test]
async fn a_deletion_ends_a_change_that_waits_for_another_server() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        let electing = elect(&env, &lc).await;
        lc.delete(2).await.unwrap();
        let err = electing.await.unwrap().unwrap_err();
        assert!(matches!(err, ShardError::Cancelled), "{err}");
        let err = lc.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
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
        let mut first = pin!(lc.install_snapshot(2, None, requests, replies));
        assert!(poll_now(first.as_mut()).is_pending());
        let (last, requests, replies) = LocalClient::open(1);
        let mut second = pin!(lc.install_snapshot(2, None, requests, replies));
        assert!(poll_now(second.as_mut()).is_pending());
        commit(&env);
        electing.await.unwrap().unwrap();

        let err = first.await.unwrap_err();
        assert!(matches!(err, ShardError::ChangeFailed { .. }), "{err}");
        // The leader ends the stream of the second without a chunk
        last.finish().await;
        second.await.unwrap();
        lc.close().await;
    })
    .await;
}

/// A deletion ends an install that waits before it: that would wait for its leader, which may be gone, once
/// it has its turn, and the deletion for it.
#[compio::test]
async fn a_deletion_ends_an_install_that_waits_before_it() {
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        let electing = elect(&env, &lc).await;
        let (_leader, requests, replies) = LocalClient::open(1);
        let mut installing = pin!(lc.install_snapshot(2, None, requests, replies));
        assert!(poll_now(installing.as_mut()).is_pending());
        // Each waits for its turn in its own call
        let ended = async { tokio::join!(installing, lc.delete(2)) };
        let ended = oxia_rt::timeout(Duration::from_secs(10), ended).await;
        let (installed, deleted) = ended.expect("the deletion waits for the install");
        deleted.unwrap();
        let err = installed.unwrap_err();
        assert!(matches!(err, ShardError::ChangeFailed { .. }), "{err}");
        electing.await.unwrap().unwrap_err();
        lc.close().await;
    })
    .await;
}

/// A new term that failed left the shard in its own, whose leader may send a snapshot since: the repeated one
/// ends that install too.
#[compio::test]
async fn a_term_that_is_repeated_after_it_failed_ends_an_install() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        env.fs.fail_at(1);
        let err = new_term(&lc, 2).await.unwrap_err();
        assert!(err.to_string().contains("simulated failure"), "{err}");
        env.fs.stop_failing();

        let (_leader, requests, replies) = LocalClient::open(1);
        let mut installing = pin!(lc.install_snapshot(1, None, requests, replies));
        assert!(poll_now(installing.as_mut()).is_pending());
        yield_now().await;
        let fencing = oxia_rt::timeout(Duration::from_secs(10), new_term(&lc, 2));
        let fenced = fencing.await.expect("it waits for the install");
        assert_eq!(fenced.unwrap().term, 2);
        installing.await.unwrap_err();
        lc.close().await;
    })
    .await;
}

/// A member without a term doesn't know the one of the snapshot that it installs until that is whole. A call
/// of an earlier leader or coordinator that comes late ends the install, as nothing says that it is late,
/// and does what it would have done before the snapshot. The leader sends another.
#[compio::test]
async fn a_late_call_ends_the_install_of_a_member_without_a_term() {
    for late in ["new_term", "delete", "install_snapshot"] {
        simulate(async |env| {
            let lc = env.open().await;
            let (_leader, requests, replies) = LocalClient::open(1);
            let mut installing = pin!(lc.install_snapshot(5, None, requests, replies));
            assert!(poll_now(installing.as_mut()).is_pending());
            yield_now().await;

            match late {
                "new_term" => {
                    assert_eq!(new_term(&lc, 3).await.unwrap().term, 3);
                    // Until the coordinator repeats the term of the leader
                    let (_leader, requests, replies) = LocalClient::open(1);
                    let again = lc.install_snapshot(5, None, requests, replies).await;
                    let err = again.unwrap_err();
                    assert!(
                        matches!(
                            err,
                            ShardError::TermInvalid {
                                term: 5,
                                current: 3
                            }
                        ),
                        "{err}"
                    );
                }
                "delete" => {
                    lc.delete(3).await.unwrap();
                    // The director then makes the next one
                    assert_eq!(env.open().await.term().await, INVALID_TERM);
                }
                _ => {
                    let (earlier, requests, replies) = LocalClient::open(1);
                    earlier.finish().await;
                    lc.install_snapshot(3, None, requests, replies)
                        .await
                        .unwrap();
                    // It had no chunk: the member has no term still, and takes the next snapshot
                    assert_eq!(lc.term().await, INVALID_TERM);
                }
            }
            let err = installing.await.unwrap_err();
            assert!(
                matches!(err, ShardError::ChangeFailed { .. }),
                "{late}: {err}"
            );
            lc.close().await;
        })
        .await;
    }
}
