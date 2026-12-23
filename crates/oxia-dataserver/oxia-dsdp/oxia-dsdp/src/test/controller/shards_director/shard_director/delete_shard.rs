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
use std::rc::Rc;
use std::task::Poll;

use oxia_db::tests::{put, puts};
use oxia_error::ProtocolError;
use oxia_wal::INVALID_OFFSET;

use super::fixtures::{INVALID_NAMESPACE, NAMESPACE, lead, simulate};
use crate::controller::shards_director::director_error::DirectorError;

#[test]
fn test_shards_director_delete_shard_leader() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let leader = sd.leader().unwrap();
        leader.write(puts(vec![put("k1", "hello")])).await.unwrap();

        sd.delete_shard(NAMESPACE, 1).await.unwrap();
        let err = sd.leader().unwrap_err();
        assert_eq!(err, ProtocolError::ResourceUnavailable);

        // Reopen
        let sd = env.shard(1);
        let leader = sd.get_or_create_leader(NAMESPACE, None).await.unwrap();
        leader.close().await.unwrap();
    });
}

#[test]
fn test_shards_director_delete_shard_leader_error() {
    simulate(async |env| {
        let sd = lead(&env, 1, 2, None).await;
        let leader = sd.leader().unwrap();
        let err = sd.delete_shard(NAMESPACE, 1).await.unwrap_err();
        assert!(matches!(err, DirectorError::Leader(_)), "{err}");

        // The leader stays in place
        assert!(Rc::ptr_eq(&sd.leader().unwrap(), &leader));
        sd.close_controller().await;
    });
}

/// A shard without a controller deletes through a follower opened for it,
/// which refuses an older term, and the shard stays without one. A delete
/// after the shard left the table, on a new slot, deletes again.
#[test]
fn test_shards_director_delete_shard_without_controller() {
    simulate(async |env| {
        let sd = lead(&env, 1, 2, None).await;
        sd.close_controller().await;

        let sd = env.shard(1);
        let err = sd.delete_shard(NAMESPACE, 1).await.unwrap_err();
        assert!(matches!(err, DirectorError::Follower(_)), "{err}");
        assert!(matches!(
            sd.follower(),
            Err(DirectorError::ShardNotMember { .. })
        ));

        sd.delete_shard(NAMESPACE, 2).await.unwrap();
        let sd = env.shard(1);
        sd.delete_shard(NAMESPACE, 2).await.unwrap();
    });
}

/// A second deletion, which waited for the first, is refused, and leaves
/// alone the files of the shard, opened again in between.
#[test]
fn test_shards_director_delete_shard_twice_at_once() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let mut first = pin!(sd.delete_shard(NAMESPACE, 1));
        let mut second = pin!(sd.delete_shard(NAMESPACE, 1));
        // The first takes the lock, and the second waits for it
        poll_fn(|cx| {
            assert!(first.as_mut().poll(cx).is_pending());
            assert!(second.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        first.await.unwrap();

        let reopened = lead(&env, 1, 1, None).await;
        let leader = reopened.leader().unwrap();
        leader.write(puts(vec![put("k1", "hello")])).await.unwrap();
        reopened.close_controller().await;

        let err = second.await.unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");

        let reopened = env.shard(1);
        let leader = reopened
            .get_or_create_leader(NAMESPACE, None)
            .await
            .unwrap();
        let response = leader.new_term(2, None).await.unwrap();
        assert_eq!(response.head_entry_id.offset, 0);
        reopened.close_controller().await;
    });
}

#[test]
fn test_shards_director_delete_shard_follower_error() {
    simulate(async |env| {
        let sd = env.shard(1);
        let follower = sd.get_or_create_follower(NAMESPACE, 2, None).await.unwrap();
        follower.new_term(2, None).await.unwrap();
        let err = sd.delete_shard(NAMESPACE, 1).await.unwrap_err();
        assert!(matches!(err, DirectorError::Follower(_)), "{err}");

        // The follower stays in place
        assert!(Rc::ptr_eq(&sd.follower().unwrap(), &follower));

        // Of the right term
        sd.delete_shard(NAMESPACE, 2).await.unwrap();
        assert!(matches!(sd.follower(), Err(DirectorError::Closed)));
    });
}

/// A shard that the node doesn't host is opened from its storage, to delete
/// it.
#[test]
fn test_shards_director_delete_shard_not_hosted() {
    simulate(async |env| {
        // A previous instance of the node wrote an entry in the shard
        let sd = lead(&env, 1, 1, None).await;
        let leader = sd.leader().unwrap();
        leader.write(puts(vec![put("k1", "hello")])).await.unwrap();
        sd.close_controller().await;

        let sd = env.shard(1);
        sd.delete_shard(NAMESPACE, 1).await.unwrap();
        assert!(matches!(sd.follower(), Err(DirectorError::Closed)));

        // The shard starts over empty
        let sd = env.shard(1);
        let leader = sd.get_or_create_leader(NAMESPACE, None).await.unwrap();
        let response = leader.new_term(2, None).await.unwrap();
        assert_eq!(response.head_entry_id.offset, INVALID_OFFSET);
        sd.close_controller().await;
    });
}

#[test]
fn test_shards_director_delete_shard_not_hosted_invalid_namespace() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.delete_shard(INVALID_NAMESPACE, 1).await.unwrap_err();
        sd.close_controller().await;
    });
}
