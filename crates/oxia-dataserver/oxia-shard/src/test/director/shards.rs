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

use std::future::pending;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use oxia_db::tests::poll_now;

use super::fixtures::{NAMESPACE, lead, simulate};
use crate::error::ShardError;
use crate::{Role, ShardDirector};

/// The slot runs a shard once: it stays as its calls left it.
#[test]
fn test_shard_director_create_keeps_the_shard() {
    simulate(async |env| {
        let director = &env.director;
        let shard = director.create(1).unwrap();
        assert_eq!(shard.id(), 1);

        shard.new_term(NAMESPACE, 3, None).await.unwrap();
        for same in [director.get(1).unwrap(), director.create(1).unwrap()] {
            assert_eq!(same.get_status().await.unwrap().term, 3);
        }
        director.close().await;
    });
}

/// A shard that isn't here has no member, and no leader, on this slot. Once the server closes,
/// every call is to be tried again.
#[test]
fn test_shard_director_get_says_why_a_shard_is_not_here() {
    simulate(async |env| {
        let director = &env.director;
        let shard = director.create(1).unwrap();
        for found in [director.get(1), director.get_leader(1)] {
            assert!(Rc::ptr_eq(&found.unwrap(), &shard));
        }
        let error = director.get(2).unwrap_err();
        assert!(matches!(error, ShardError::NotMember), "{error}");
        let error = director.get_leader(2).unwrap_err();
        let role = Role::NotMember;
        let not_leader = matches!(error, ShardError::NotLeader { role: r } if r == role);
        assert!(not_leader, "{error}");

        director.close().await;
        for missing in [director.get(2), director.get_leader(2)] {
            let error = missing.unwrap_err();
            assert!(matches!(error, ShardError::Closed), "{error}");
        }
    });
}

/// A deleted shard stays, and refuses its calls, until the director forgets
/// it. The next one of its id is a new one.
#[test]
fn test_shard_director_remove_forgets_a_deleted_shard() {
    simulate(async |env| {
        let director = &env.director;
        let shard = director.create(1).unwrap();
        shard.open(NAMESPACE, None).await.unwrap();
        shard.delete(NAMESPACE, -1).await.unwrap();
        let deleted = director.get(1).unwrap();
        let err = deleted.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");

        director.remove(1);
        director.get(1).unwrap_err();

        let new = director.create(1).unwrap();
        new.open(NAMESPACE, None).await.unwrap();
        let err = deleted.open(NAMESPACE, None).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        director.close().await;
    });
}

/// The shards stay, closed, for the calls that come late, and no other comes.
#[test]
fn test_shard_director_close_closes_the_shards() {
    simulate(async |env| {
        let director = &env.director;
        let leading = lead(&env, 1, 1, None).await;
        let following = director.create(2).unwrap();
        following.open(NAMESPACE, None).await.unwrap();
        // No call opened it
        let unopened = director.create(3).unwrap();

        // The second time does nothing
        for _ in 0..2 {
            director.close().await;
            for shard in [&leading, &following, &unopened] {
                let here = director.get(shard.id()).unwrap();
                for err in [
                    here.get_status().await.unwrap_err(),
                    here.open(NAMESPACE, None).await.unwrap_err(),
                    here.freeze(1, true).await.unwrap_err(),
                    here.reading().await.unwrap_err(),
                ] {
                    assert!(matches!(err, ShardError::Closed), "{err}");
                }
            }
            for id in 1..=4 {
                let err = director.create(id).unwrap_err();
                assert!(matches!(err, ShardError::Closed), "{err}");
            }
        }
    });
}

/// The shards close together: a client that reads from one holds that one up, and no other. All of
/// them refuse their calls from the start, and end the streams of their clients: another member may
/// lead them already.
#[test]
fn test_shard_director_close_ends_the_calls_of_every_shard_at_once() {
    simulate(async |env| {
        let first = lead(&env, 1, 1, None).await;
        let second = lead(&env, 2, 1, None).await;
        let reading = first.reading().await.unwrap();
        let mut streaming = pin!(second.while_leading(pending::<()>()));
        assert!(poll_now(streaming.as_mut()).is_pending());
        let mut closing = pin!(env.director.close());
        assert!(poll_now(closing.as_mut()).is_pending());
        assert!(matches!(streaming.await, Ok(None)));
        for err in [
            second.new_term(NAMESPACE, 2, None).await.unwrap_err(),
            second.reading().await.unwrap_err(),
            second.keep_alive(0).await.unwrap_err(),
            second.get_status().await.unwrap_err(),
        ] {
            assert!(matches!(err, ShardError::Closed), "{err}");
        }
        let closed = oxia_rt::timeout(Duration::from_secs(10), second.close()).await;
        closed.expect("the first holds it up").unwrap();
        assert!(poll_now(closing.as_mut()).is_pending());
        drop(reading);
        closing.await;
    });
}
