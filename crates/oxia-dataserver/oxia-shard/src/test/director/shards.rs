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

//! The tests of the shards that a director holds.

use std::pin::pin;
use std::time::Duration;

use futures_util::{StreamExt, stream};
use oxia_db::tests::poll_now;

use super::fixtures::{ASSIGNED, NAMESPACE, lead, simulate};
use crate::error::ShardError;
use crate::{
    INVALID_OFFSET, Leadership, Role, ShardControl, ShardDirector, ShardReplication, ShardSession,
    ShardWriter,
};

/// The slot runs a shard once: it stays as its calls left it.
#[compio::test]
async fn test_shard_director_get_or_create_keeps_the_shard() {
    simulate(async |env| {
        let director = &env.director;
        let shard = director.get_or_create(1, NAMESPACE).unwrap();
        assert_eq!(shard.id(), 1);

        shard.new_term(Some(3), None).await.unwrap();
        for same in [director.get(1, None), director.get_or_create(1, NAMESPACE)] {
            assert!(same.unwrap().is_same(&shard));
        }
        assert_eq!(shard.get_status().await.unwrap().term, 3);
        director.close().await;
    })
    .await;
}

/// A shard that isn't here has no member, and no leader, on this slot. Once the server closes,
/// every call is to be tried again.
#[compio::test]
async fn test_shard_director_get_says_why_a_shard_is_not_here() {
    simulate(async |env| {
        let director = &env.director;
        director.get_or_create(1, NAMESPACE).unwrap();
        for role in [None, Some(Role::Follower)] {
            let error = director.get(2, role).unwrap_err();
            assert!(matches!(error, ShardError::NotMember), "{error}");
        }
        let error = director.get(2, Some(Role::Leader)).unwrap_err();
        let role = Role::NotMember;
        let not_leader = matches!(error, ShardError::NotLeader { role: r } if r == role);
        assert!(not_leader, "{error}");

        director.close().await;
        for role in [None, Some(Role::Follower), Some(Role::Leader)] {
            let error = director.get(2, role).unwrap_err();
            assert!(matches!(error, ShardError::Closed), "{error}");
        }
    })
    .await;
}

/// A slot makes only the shards that it is assigned, as another slot may have the others, and a deleted
/// one only once it is assigned again: a call that was routed to it before doesn't bring it back.
#[compio::test]
async fn test_shard_director_makes_only_the_shards_of_its_slot() {
    simulate(async |env| {
        let director = &env.director;
        let error = director.get_or_create(ASSIGNED, NAMESPACE).unwrap_err();
        assert!(matches!(error, ShardError::NotMember), "{error}");
        director.get(ASSIGNED, None).unwrap_err();

        for _ in 0..2 {
            director.assign(ASSIGNED);
            director.get(ASSIGNED, None).unwrap_err();
            let shard = director.get_or_create(ASSIGNED, NAMESPACE).unwrap();
            shard.delete(1).await.unwrap();
            director.remove(ASSIGNED);
            let error = director.get_or_create(ASSIGNED, NAMESPACE).unwrap_err();
            assert!(matches!(error, ShardError::NotMember), "{error}");
        }
    })
    .await;
}

/// A shard is given in the role that the call expects, or in any role to one that expects none. A
/// client that expects a leader hears the role of the shard, which tells it where to go.
#[compio::test]
async fn test_shard_director_get_checks_the_role() {
    simulate(async |env| {
        let director = &env.director;
        let shard = director.get_or_create(1, NAMESPACE).unwrap();
        let check = |role| {
            director.get(1, None).unwrap();
            assert!(director.get(1, Some(role)).unwrap().is_same(&shard));
            for other in [Role::NotMember, Role::Fenced, Role::Follower, Role::Leader] {
                if other == role {
                    continue;
                }
                let error = director.get(1, Some(other)).unwrap_err();
                let refused = match error {
                    ShardError::NotLeader { role: r } => r == role && other == Role::Leader,
                    ShardError::RoleInvalid { role: r } => r == role && other != Role::Leader,
                    _ => false,
                };
                assert!(refused, "{other:?} of a {role:?}: {error}");
            }
        };
        check(Role::NotMember);
        shard.new_term(Some(1), None).await.unwrap();
        check(Role::Fenced);
        let leadership = Leadership {
            term: 1,
            replication_factor: 1,
            ..Leadership::default()
        };
        shard.become_leader(leadership).await.unwrap();
        check(Role::Leader);
        shard.truncate(1, INVALID_OFFSET).await.unwrap();
        check(Role::Follower);

        // A closed one has no role, but is here for the late calls
        shard.close().await;
        for role in [Role::Fenced, Role::Follower, Role::Leader] {
            let error = director.get(1, Some(role)).unwrap_err();
            assert!(matches!(error, ShardError::Closed), "{error}");
        }
        assert!(director.get(1, None).unwrap().is_same(&shard));
        director.close().await;
    })
    .await;
}

/// A deleted shard stays, and refuses its calls, until the director forgets
/// it. The next one of its id is a new one.
#[compio::test]
async fn test_shard_director_remove_forgets_a_deleted_shard() {
    simulate(async |env| {
        let director = &env.director;
        let shard = director.get_or_create(1, NAMESPACE).unwrap();
        shard.open(None).await.unwrap();
        shard.delete(-1).await.unwrap();
        let deleted = director.get(1, None).unwrap();
        let err = deleted.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");

        director.remove(1);
        director.get(1, None).unwrap_err();
        director.assign(1);

        let new = director.get_or_create(1, NAMESPACE).unwrap();
        new.open(None).await.unwrap();
        let err = deleted.open(None).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        director.close().await;
    })
    .await;
}

/// The shards stay, closed, for the calls that come late, and no other comes.
#[compio::test]
async fn test_shard_director_close_closes_the_shards() {
    simulate(async |env| {
        let director = &env.director;
        let leading = lead(&env, 1, 1, None).await;
        let following = director.get_or_create(2, NAMESPACE).unwrap();
        following.open(None).await.unwrap();
        // No call opened it
        let unopened = director.get_or_create(3, NAMESPACE).unwrap();

        // The second time does nothing
        for _ in 0..2 {
            director.close().await;
            for shard in [&leading, &following, &unopened] {
                let here = director.get(shard.id(), None).unwrap();
                for err in [
                    here.get_status().await.unwrap_err(),
                    here.open(None).await.unwrap_err(),
                    here.freeze(1, true).await.unwrap_err(),
                    here.reading().await.unwrap_err(),
                ] {
                    assert!(matches!(err, ShardError::Closed), "{err}");
                }
            }
            for id in 1..=4 {
                let err = director.get_or_create(id, NAMESPACE).unwrap_err();
                assert!(matches!(err, ShardError::Closed), "{err}");
            }
        }
    })
    .await;
}

/// The shards close together: a client that reads from one holds that one up, and no other. All of
/// them refuse their calls from the start, and end the streams of their clients: another member may
/// lead them already.
#[compio::test]
async fn test_shard_director_close_ends_the_calls_of_every_shard_at_once() {
    simulate(async |env| {
        let first = lead(&env, 1, 1, None).await;
        let second = lead(&env, 2, 1, None).await;
        let reading = first.reading().await.unwrap();
        let mut streaming = pin!(second.write_stream(stream::pending::<Result<_, ShardError>>()));
        assert!(poll_now(streaming.next()).is_pending());
        let mut closing = pin!(env.director.close());
        assert!(poll_now(closing.as_mut()).is_pending());
        let ended = streaming.next().await;
        assert!(
            matches!(ended, Some(Err(ShardError::NotLeader { .. }))),
            "{ended:?}"
        );
        for err in [
            second.new_term(Some(2), None).await.unwrap_err(),
            second.reading().await.unwrap_err(),
            second.keep_alive(0).await.unwrap_err(),
            second.get_status().await.unwrap_err(),
        ] {
            assert!(matches!(err, ShardError::Closed), "{err}");
        }
        let closed = oxia_rt::timeout(Duration::from_secs(10), second.close()).await;
        closed.expect("the first holds it up");
        assert!(poll_now(closing.as_mut()).is_pending());
        drop(reading);
        closing.await;
    })
    .await;
}
