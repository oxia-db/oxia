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

use oxia_db::INVALID_OFFSET;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use oxia_db::tests::{poll_now, put, puts};
use oxia_rt::yield_now;

use crate::director::tests::{INVALID_NAMESPACE, NAMESPACE, follow_with_entry, lead, simulate};
use crate::error::ShardError;
use crate::{Role, ShardControl, ShardDirector, ShardReplication};

#[compio::test]
async fn test_shards_director_delete_shard_leader() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        sd.write_and_wait(puts(vec![put("k1", "hello")]))
            .await
            .unwrap();

        sd.delete(NAMESPACE, 1).await.unwrap();
        let err = sd.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");

        // Reopen
        let sd = env.shard(1);
        assert_eq!(sd.open(NAMESPACE, None).await.unwrap(), -1);
        sd.close().await.unwrap();
    })
    .await;
}

/// A member whose files are going is none any more, even while a reader holds them up: a
/// coordinator that adds it again would take its status for the one of the new member.
#[compio::test]
async fn test_shards_director_the_status_of_a_shard_while_it_is_deleted() {
    for leads in [true, false] {
        simulate(async move |env| {
            let sd = if leads {
                lead(&env, 1, 1, None).await
            } else {
                let sd = env.shard(1);
                follow_with_entry(&sd).await;
                sd
            };
            let reading = sd.db().await.unwrap();
            let mut deleting = pin!(sd.delete(NAMESPACE, 1));
            let told = async {
                loop {
                    match sd.get_status().await {
                        Ok(_) => oxia_rt::sleep(Duration::from_millis(1)).await,
                        Err(err) => break err,
                    }
                }
            };
            let err = tokio::select! {
                deleted = &mut deleting => panic!("it doesn't wait for the reader: {deleted:?}"),
                err = told => err,
            };
            assert!(matches!(err, ShardError::NotMember), "{err}");
            drop(reading);
            deleting.await.unwrap();
        })
        .await;
    }
}

#[compio::test]
async fn test_shards_director_delete_shard_leader_error() {
    simulate(async |env| {
        let sd = lead(&env, 1, 2, None).await;
        let err = sd.delete(NAMESPACE, 1).await.unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");

        // The shard still leads
        assert_eq!(sd.settled_role().await, Role::Leader);
        sd.write_and_wait(puts(vec![put("k1", "hello")]))
            .await
            .unwrap();
        sd.close().await.unwrap();
    })
    .await;
}

/// A shard that no call opened opens to be deleted, and refuses an older term. A
/// delete after the shard left the table, on a new handle, deletes again.
#[compio::test]
async fn test_shards_director_delete_shard_that_no_call_opened() {
    simulate(async |env| {
        let sd = lead(&env, 1, 2, None).await;
        sd.close().await.unwrap();

        let sd = env.shard(1);
        let err = sd.delete(NAMESPACE, 1).await.unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
        assert_eq!(
            (sd.settled_role().await, sd.term().await),
            (Role::Fenced, 2)
        );

        sd.delete(NAMESPACE, 2).await.unwrap();
        let sd = env.shard(1);
        sd.delete(NAMESPACE, 2).await.unwrap();
    })
    .await;
}

/// The calls that wait for a deletion, whatever they are, hear that the shard is closed, and don't
/// open its files again. Its close, once it is deleted, has nothing left to close.
#[compio::test]
async fn the_calls_that_wait_for_a_deletion_are_refused() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let reading = sd.db().await.unwrap();
        let mut deleting = pin!(sd.delete(NAMESPACE, 1));
        let mut fencing = pin!(sd.new_term(NAMESPACE, Some(2), None));
        let mut truncating = pin!(sd.truncate(NAMESPACE, 1, 0));
        assert!(poll_now(deleting.as_mut()).is_pending());
        // It is under way
        yield_now().await;
        poll_fn(|cx| {
            assert!(deleting.as_mut().poll(cx).is_pending());
            assert!(fencing.as_mut().poll(cx).is_pending());
            assert!(truncating.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(reading);
        deleting.await.unwrap();
        let err = env.director.get(1, Some(Role::Leader)).unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = fencing.await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = truncating.await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        sd.close().await.unwrap();

        let sd = env.shard(1);
        assert_eq!(sd.open(NAMESPACE, None).await.unwrap(), -1);
        sd.close().await.unwrap();
    })
    .await;
}

/// A later term that comes in the same turn as a deletion goes ahead of it: the shard refuses the
/// deletion, which is of an earlier term.
#[compio::test]
async fn a_later_term_goes_ahead_of_a_deletion_that_comes_with_it() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let mut deleting = pin!(sd.delete(NAMESPACE, 1));
        assert!(poll_now(deleting.as_mut()).is_pending());
        sd.new_term(NAMESPACE, Some(2), None).await.unwrap();
        let err = deleting.await.unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
        assert_eq!(
            (sd.settled_role().await, sd.term().await),
            (Role::Fenced, 2)
        );
        sd.close().await.unwrap();
    })
    .await;
}

/// A close that comes while the shard is deleted waits for the deletion, which is answered.
#[compio::test]
async fn a_close_waits_for_the_deletion_that_is_under_way() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let reading = sd.db().await.unwrap();
        let mut deleting = pin!(sd.delete(NAMESPACE, 1));
        let mut closing = pin!(sd.close());
        tokio::select! {
            biased;
            deleted = &mut deleting => panic!("it doesn't wait for the reader: {deleted:?}"),
            () = oxia_rt::sleep(Duration::from_millis(50)) => {}
        }
        tokio::select! {
            biased;
            closed = &mut closing => panic!("it doesn't wait for the deletion: {closed:?}"),
            () = oxia_rt::sleep(Duration::from_millis(50)) => {}
        }
        drop(reading);
        closing.await.unwrap();
        deleting.await.unwrap();

        let sd = env.shard(1);
        assert_eq!(sd.open(NAMESPACE, None).await.unwrap(), -1);
        sd.close().await.unwrap();
    })
    .await;
}

/// A second deletion, which waited for the first, is refused, and leaves
/// alone the files of the shard, opened again in between.
#[compio::test]
async fn test_shards_director_delete_shard_twice_at_once() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let mut first = pin!(sd.delete(NAMESPACE, 1));
        let mut second = pin!(sd.delete(NAMESPACE, 1));
        // The first is under way, and the second waits for it
        poll_fn(|cx| {
            assert!(first.as_mut().poll(cx).is_pending());
            assert!(second.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        first.await.unwrap();

        let reopened = lead(&env, 1, 1, None).await;
        let written = reopened
            .write_and_wait(puts(vec![put("k1", "hello")]))
            .await;
        written.unwrap();
        reopened.close().await.unwrap();

        let err = second.await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");

        let reopened = env.shard(1);
        let response = reopened.new_term(NAMESPACE, Some(2), None).await.unwrap();
        assert_eq!(response.head_entry_id.offset, 0);
        reopened.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_shards_director_delete_shard_follower_error() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.new_term(NAMESPACE, Some(2), None).await.unwrap();
        let err = sd.delete(NAMESPACE, 1).await.unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");

        // The shard stays in place
        assert_eq!(
            (sd.settled_role().await, sd.term().await),
            (Role::Fenced, 2)
        );

        // Of the right term
        sd.delete(NAMESPACE, 2).await.unwrap();
        let err = sd.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
}

/// A shard that the node doesn't host is opened from its storage, to delete
/// it.
#[compio::test]
async fn test_shards_director_delete_shard_not_hosted() {
    simulate(async |env| {
        // A previous instance of the node wrote an entry in the shard
        let sd = lead(&env, 1, 1, None).await;
        sd.write_and_wait(puts(vec![put("k1", "hello")]))
            .await
            .unwrap();
        sd.close().await.unwrap();

        let sd = env.shard(1);
        sd.delete(NAMESPACE, 1).await.unwrap();

        // The shard starts over empty
        let sd = env.shard(1);
        let response = sd.new_term(NAMESPACE, Some(2), None).await.unwrap();
        assert_eq!(response.head_entry_id.offset, INVALID_OFFSET);
        sd.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_shards_director_delete_shard_not_hosted_invalid_namespace() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.delete(INVALID_NAMESPACE, 1).await.unwrap_err();
        let err = sd.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        sd.close().await.unwrap();
    })
    .await;
}
