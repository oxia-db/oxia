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

//! The tests of the deletion of a shard.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use oxia_db::tests::poll_now;
use oxia_rt::yield_now;

use crate::director::tests::{INVALID_NAMESPACE, fenced, simulate};
use crate::error::ShardError;
use crate::{Role, ShardControl, ShardDirector};

/// A shard that no call opened opens to be deleted, and refuses an older term. A
/// delete after the shard left the table, on a new handle, deletes again.
#[compio::test]
async fn test_shards_director_delete_shard_that_no_call_opened() {
    simulate(async |env| {
        let sd = fenced(&env, 1, 2, None).await;
        sd.close().await;

        let sd = env.shard(1);
        let err = sd.delete(1).await.unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
        assert_eq!(
            (sd.settled_role().await, sd.term().await),
            (Role::Fenced, 2)
        );

        sd.delete(2).await.unwrap();
        let sd = env.shard(1);
        sd.delete(2).await.unwrap();
    })
    .await;
}

/// The calls that wait for a deletion, whatever they are, hear that the shard is closed, and don't
/// open its files again. Its close, once it is deleted, has nothing left to close.
#[compio::test]
async fn the_calls_that_wait_for_a_deletion_are_refused() {
    simulate(async |env| {
        let sd = fenced(&env, 1, 1, None).await;
        let reading = sd.db().await.unwrap();
        let mut deleting = pin!(sd.delete(1));
        let mut fencing = pin!(sd.new_term(Some(2), None));
        let mut fencing_again = pin!(sd.new_term(Some(3), None));
        assert!(poll_now(deleting.as_mut()).is_pending());
        // It is under way
        yield_now().await;
        poll_fn(|cx| {
            assert!(deleting.as_mut().poll(cx).is_pending());
            assert!(fencing.as_mut().poll(cx).is_pending());
            assert!(fencing_again.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(reading);
        deleting.await.unwrap();
        let err = env.director.get(1, Some(Role::Leader)).unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = fencing.await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = fencing_again.await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        sd.close().await;

        let sd = env.shard(1);
        assert_eq!(sd.open(None).await.unwrap(), -1);
        sd.close().await;
    })
    .await;
}

/// A close that comes while the shard is deleted waits for the deletion, which is answered.
#[compio::test]
async fn a_close_waits_for_the_deletion_that_is_under_way() {
    simulate(async |env| {
        let sd = fenced(&env, 1, 1, None).await;
        let reading = sd.db().await.unwrap();
        let mut deleting = pin!(sd.delete(1));
        let mut closing = pin!(sd.close());
        tokio::select! {
            biased;
            deleted = &mut deleting => panic!("it doesn't wait for the reader: {deleted:?}"),
            () = oxia_rt::sleep(Duration::from_millis(50)) => {}
        }
        tokio::select! {
            biased;
            () = &mut closing => panic!("it doesn't wait for the deletion"),
            () = oxia_rt::sleep(Duration::from_millis(50)) => {}
        }
        drop(reading);
        closing.await;
        deleting.await.unwrap();

        let sd = env.shard(1);
        assert_eq!(sd.open(None).await.unwrap(), -1);
        sd.close().await;
    })
    .await;
}

#[compio::test]
async fn test_shards_director_delete_shard_follower_error() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.new_term(Some(2), None).await.unwrap();
        let err = sd.delete(1).await.unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");

        // The shard stays in place
        assert_eq!(
            (sd.settled_role().await, sd.term().await),
            (Role::Fenced, 2)
        );

        // Of the right term
        sd.delete(2).await.unwrap();
        let err = sd.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
}

#[compio::test]
async fn test_shards_director_delete_shard_not_hosted_invalid_namespace() {
    simulate(async |env| {
        env.director
            .get_or_create(1, INVALID_NAMESPACE)
            .unwrap_err();
        let err = env.director.get(1, None).unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
    })
    .await;
}
