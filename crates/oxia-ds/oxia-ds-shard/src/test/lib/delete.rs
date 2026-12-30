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

use oxia_ds_db::INVALID_OFFSET;
use std::pin::pin;
use std::time::Duration;

use oxia_ds_db::tests::{poll_now, put, puts};
use oxia_rt::yield_now;

use crate::director::tests::{INVALID_NAMESPACE, follow_with_entry, lead, simulate};
use crate::error::ShardError;
use crate::tests::called;
use crate::{Role, ShardControl, ShardDirector, ShardReplication};

#[compio::test]
async fn test_shards_director_delete_shard_leader() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        sd.write_and_wait(puts(vec![put("k1", "hello")]))
            .await
            .unwrap();

        sd.delete(1).await.unwrap();
        let err = sd.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");

        // Reopen
        let sd = env.shard(1);
        assert_eq!(sd.open(None).await.unwrap(), -1);
        sd.close().await;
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
            let mut deleting = called(&sd, async |sd| sd.delete(1).await);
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
        let err = sd.delete(1).await.unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");

        // The shard still leads
        assert_eq!(sd.settled_role().await, Role::Leader);
        sd.write_and_wait(puts(vec![put("k1", "hello")]))
            .await
            .unwrap();
        sd.close().await;
    })
    .await;
}

/// A shard that no call opened opens to be deleted, and refuses an older term. A
/// delete after the shard left the table, on a new handle, deletes again.
#[compio::test]
async fn test_shards_director_delete_shard_that_no_call_opened() {
    simulate(async |env| {
        let sd = lead(&env, 1, 2, None).await;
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
        let sd = lead(&env, 1, 1, None).await;
        let reading = sd.db().await.unwrap();
        let mut deleting = called(&sd, async |sd| sd.delete(1).await);
        let mut fencing = called(&sd, async |sd| sd.new_term(Some(2), None).await);
        let mut truncating = called(&sd, async |sd| sd.truncate(1, 0).await);
        assert!(poll_now(&mut deleting).is_pending());
        // It is under way
        yield_now().await;
        assert!(poll_now(&mut deleting).is_pending());
        assert!(poll_now(&mut fencing).is_pending());
        assert!(poll_now(&mut truncating).is_pending());
        drop(reading);
        deleting.await.unwrap();
        let err = env.director.get(1).unwrap().reading().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = fencing.await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = truncating.await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        sd.close().await;

        let sd = env.shard(1);
        assert_eq!(sd.open(None).await.unwrap(), -1);
        sd.close().await;
    })
    .await;
}

/// A later term that comes right behind a deletion doesn't stop it, as in Go, where they have the lock in
/// turn: it hears that the shard is closed, and the coordinator, which repeats it, gets a new member, whose
/// log is empty.
#[compio::test]
async fn a_later_term_behind_a_deletion_finds_the_shard_closed() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        sd.write_and_wait(puts(vec![put("k1", "hello")]))
            .await
            .unwrap();
        let mut deleting = called(&sd, async |sd| sd.delete(1).await);
        assert!(poll_now(&mut deleting).is_pending());
        let fencing = called(&sd, async |sd| sd.new_term(Some(2), None).await);
        let err = fencing.await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        deleting.await.unwrap();

        let sd = env.shard(1);
        let fenced = sd.new_term(Some(2), None).await.unwrap();
        assert_eq!(fenced.head_entry_id.offset, INVALID_OFFSET);
        sd.close().await;
    })
    .await;
}

/// A close that comes while the shard is deleted waits for the deletion, which is answered.
#[compio::test]
async fn a_close_waits_for_the_deletion_that_is_under_way() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let reading = sd.db().await.unwrap();
        let mut deleting = called(&sd, async |sd| sd.delete(1).await);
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

/// A second deletion, which waited for the first, is refused, and leaves
/// alone the files of the shard, opened again in between.
#[compio::test]
async fn test_shards_director_delete_shard_twice_at_once() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let mut first = called(&sd, async |sd| sd.delete(1).await);
        let mut second = called(&sd, async |sd| sd.delete(1).await);
        // The first is under way, and the second waits for it
        assert!(poll_now(&mut first).is_pending());
        assert!(poll_now(&mut second).is_pending());
        first.await.unwrap();

        let reopened = lead(&env, 1, 1, None).await;
        let written = reopened
            .write_and_wait(puts(vec![put("k1", "hello")]))
            .await;
        written.unwrap();
        reopened.close().await;

        let err = second.await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");

        let reopened = env.shard(1);
        let response = reopened.new_term(Some(2), None).await.unwrap();
        assert_eq!(response.head_entry_id.offset, 0);
        reopened.close().await;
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
        sd.close().await;

        let sd = env.shard(1);
        sd.delete(1).await.unwrap();

        // The shard starts over empty
        let sd = env.shard(1);
        let response = sd.new_term(Some(2), None).await.unwrap();
        assert_eq!(response.head_entry_id.offset, INVALID_OFFSET);
        sd.close().await;
    })
    .await;
}

#[compio::test]
async fn test_shards_director_delete_shard_not_hosted_invalid_namespace() {
    simulate(async |env| {
        env.director
            .get_or_create(1, INVALID_NAMESPACE)
            .unwrap_err();
        let err = env.director.get(1).unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
    })
    .await;
}
