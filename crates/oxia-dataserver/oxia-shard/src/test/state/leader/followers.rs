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

//! The tests of the followers.

use oxia_proto::io::oxia::proto::v1::Status;
use oxia_rt::spawn;
use std::time::Duration;

use crate::Role;

use super::fixtures::{Env, Lc, simulate};
use super::requests::{become_leader_request, become_leader_with, get, new_term, write};
use crate::error::ShardError;
use crate::state::leader::quorum::NO_OP_VALUE;
use oxia_db::{INVALID_OFFSET, INVALID_TERM};

#[compio::test]
async fn test_leader_controller_become_leader_with_follower_seeded_from_snapshot() {
    // The first entry of the leader's log, or -1 for none, the follower's
    // offset, and the first entry it gets, or -1 for a snapshot
    for (wal_first_offset, follower_offset, first_append) in [
        (0, 5, 6),
        (6, 5, 6),
        (8, 5, INVALID_OFFSET),
        (INVALID_OFFSET, 9, 10),
        (INVALID_OFFSET, 5, INVALID_OFFSET),
    ] {
        simulate(async |env| {
            env.seed(wal_first_offset, 10, 1).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();
            become_leader_with(
                &lc,
                &become_leader_request(2, 3, &[("f1", INVALID_TERM, follower_offset)]),
            )
            .await
            .unwrap();
            let _ = oxia_rt::timeout(Duration::from_millis(100), write(&lc, "other-key")).await;

            assert!(
                env.replication_provider.truncates.borrow().is_empty(),
                "the empty wal of the follower got truncated"
            );
            env.check_first_append("f1", first_append).await;
            lc.close().await;
        })
        .await;
    }
}

#[compio::test]
async fn test_leader_controller_become_leader_with_empty_wal_and_follower_with_entries() {
    for follower_offset in [9, 5, 12] {
        simulate(async |env| {
            env.seed(INVALID_OFFSET, 0, 0).await;
            let lc = env.open().await;
            new_term(&lc, 2).await.unwrap();
            let result = become_leader_with(
                &lc,
                &become_leader_request(2, 3, &[("f1", 0, follower_offset)]),
            )
            .await;
            if follower_offset == 12 {
                let err = result.unwrap_err();
                assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
            } else {
                result.unwrap();
                assert!(
                    env.replication_provider.truncates.borrow().is_empty(),
                    "the follower got truncated"
                );
                env.check_first_append("f1", INVALID_OFFSET).await;
            }
            lc.close().await;
        })
        .await;
    }
}

#[compio::test]
async fn test_leader_controller_become_leader_rejects_a_follower_of_a_higher_term() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let err = become_leader_with(&lc, &become_leader_request(1, 2, &[("f1", 0, 0)]))
            .await
            .unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_become_leader_commits_earlier_terms_with_an_entry_of_its_term_with_followers()
 {
    simulate(async |env| {
        env.append_writes(0..1).await;
        env.replication_provider.manual_acks.set(true);
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();

        let mut leading = spawn({
            let lc = lc.clone();
            async move {
                become_leader_with(
                    &lc,
                    &become_leader_request(2, 3, &[("f1", INVALID_TERM, INVALID_OFFSET)]),
                )
                .await
            }
        });
        env.eventually(async || !env.replication_provider.entries("f1").is_empty())
            .await;
        assert_eq!(env.replication_provider.entries("f1")[0].term, 1);
        env.replication_provider.ack("f1", 0);

        env.eventually(async || env.replication_provider.entries("f1").len() == 2)
            .await;
        let entry = env.replication_provider.entries("f1")[1].clone();
        assert_eq!((entry.term, entry.offset), (2, 1));
        assert_eq!(entry.value, NO_OP_VALUE);
        assert!(
            oxia_rt::timeout(Duration::from_millis(100), &mut leading)
                .await
                .is_err(),
            "BecomeLeader returned before the entry of its term is committed"
        );

        env.replication_provider.ack("f1", 1);
        leading.await.unwrap().unwrap();
        assert_eq!(lc.settled_role().await, Role::Leader);
        assert_eq!(
            get(&lc.db().await.unwrap(), "key-0").await.status,
            Status::OK
        );
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_become_leader_rejects_more_followers_than_the_replication_factor() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let invalid = (INVALID_TERM, INVALID_OFFSET);
        let request = become_leader_request(
            1,
            2,
            &[("f1", invalid.0, invalid.1), ("f2", invalid.0, invalid.1)],
        );
        let err = become_leader_with(&lc, &request).await.unwrap_err();
        assert!(matches!(err, ShardError::TooManyFollowers { .. }), "{err}");
        assert_eq!(lc.settled_role().await, Role::Fenced);
        lc.close().await;
    })
    .await;
}

/// A new leader opens the streams of its followers in the same order on each
/// run, as `BecomeLeader` encodes them in the order of their names: in the
/// order of a hash map, which differs between two runs of a process, a seed of
/// the simulation wouldn't replay.
#[compio::test]
async fn test_leader_controller_become_leader_opens_the_streams_in_the_same_order() {
    let first = simulate(streams_opened).await;
    assert_eq!(first.len(), FOLLOWERS.len());
    assert_eq!(simulate(streams_opened).await, first);
}

/// The close of a leader ends the streams of its followers in the same order
/// on each run, as it closes them in the order of their names: in the order of
/// a hash map, which differs between two runs of a process, a seed of the
/// simulation wouldn't replay.
#[compio::test]
async fn test_leader_controller_close_ends_the_streams_in_the_same_order() {
    let first = simulate(streams_ended).await;
    assert_eq!(first.len(), FOLLOWERS.len());
    assert_eq!(simulate(streams_ended).await, first);
}

/// The followers of [`leader_with_followers`], in no order.
const FOLLOWERS: [&str; 8] = ["f5", "f2", "f8", "f1", "f7", "f3", "f6", "f4"];

/// A leader of term 5 whose `BecomeLeader` names the [`FOLLOWERS`].
async fn leader_with_followers(env: &Env) -> Lc {
    let lc = env.open().await;
    new_term(&lc, 5).await.unwrap();
    let heads: Vec<_> = FOLLOWERS
        .iter()
        .map(|follower| (*follower, INVALID_TERM, INVALID_OFFSET))
        .collect();
    let replication_factor = u32::try_from(FOLLOWERS.len()).unwrap() + 1;
    become_leader_with(&lc, &become_leader_request(5, replication_factor, &heads))
        .await
        .unwrap();
    lc
}

/// The followers whose streams a new leader opens, in the order it opens them.
async fn streams_opened(env: Env) -> Vec<String> {
    let lc = leader_with_followers(&env).await;
    env.eventually(async || env.replication_provider.open.get() == 8)
        .await;
    lc.close().await;
    let streams = env.replication_provider.streams.borrow();
    streams
        .iter()
        .map(|opened| opened.follower.clone())
        .collect()
}

/// The followers whose streams the close of a leader ends, in the order they
/// end.
async fn streams_ended(env: Env) -> Vec<String> {
    let lc = leader_with_followers(&env).await;
    env.eventually(async || env.replication_provider.open.get() == 8)
        .await;
    env.replication_provider.ended.borrow_mut().clear();
    lc.close().await;
    env.replication_provider.ended.take()
}
