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

//! The tests of the shards that a director keeps.

use super::fixtures::{NAMESPACE, lead, simulate};
use crate::error::ShardError;
use crate::shard::director::gate::Place;
use crate::shard::director::tests::TestShard;
use crate::shard::term::Role;

/// The core runs a shard once: it stays as its calls left it.
#[test]
fn test_shard_director_create_keeps_the_shard() {
    simulate(async |env| {
        let director = &env.director;
        assert!(!director.contains(1));
        director.create(1).unwrap();
        assert!(director.contains(1));
        assert!(!director.contains(2));

        director.new_term(NAMESPACE, 1, 3, None).await.unwrap();
        director.create(1).unwrap();
        assert_eq!(director.get_status(1).await.unwrap().term, 3);
        director.close().await;
    });
}

/// A core that doesn't run a shard says so, but to a call that opens it: another call
/// deleted the shard since the core of the call created it, so the caller tries again. Once
/// the server closes, every call is to be tried again.
#[test]
fn test_shard_director_calls_to_a_shard_that_is_not_here() {
    simulate(async |env| {
        let shard = TestShard::of(&env.director, 1);
        let err = shard.open(NAMESPACE, None).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = shard.delete(NAMESPACE, 1).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = shard.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        let role = Role::NotMember;
        for err in [
            shard.freeze(1, true).await.unwrap_err(),
            shard.reader().await.unwrap_err(),
        ] {
            let not_leader = matches!(err, ShardError::NotLeader { role: r } if r == role);
            assert!(not_leader, "{err}");
        }

        env.director.close().await;
        for err in [
            shard.open(NAMESPACE, None).await.unwrap_err(),
            shard.get_status().await.unwrap_err(),
            shard.freeze(1, true).await.unwrap_err(),
            shard.reader().await.unwrap_err(),
        ] {
            assert!(matches!(err, ShardError::Closed), "{err}");
        }
    });
}

/// A deleted shard stays, and refuses its calls, until the director forgets
/// it. The next one of its id is a new one.
#[test]
fn test_shard_director_remove_forgets_a_deleted_shard() {
    simulate(async |env| {
        let director = &env.director;
        let shard = TestShard::create(director, 1);
        shard.open(NAMESPACE, None).await.unwrap();
        shard.delete(NAMESPACE, -1).await.unwrap();
        assert!(director.contains(1));
        let err = shard.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");

        assert_eq!(director.deleted(), 0);
        director.remove(1);
        assert_eq!(director.deleted(), 1);
        assert!(!director.contains(1));
        let err = shard.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");

        director.create(1).unwrap();
        shard.open(NAMESPACE, None).await.unwrap();
        director.close().await;
    });
}

#[test]
fn test_shard_director_close_closes_the_shards() {
    simulate(async |env| {
        let director = &env.director;
        let leading = lead(&env, 1, 1, None).await;
        let following = TestShard::create(director, 2);
        following.open(NAMESPACE, None).await.unwrap();
        let gates = [1, 2].map(|shard| director.gate(shard, ShardError::NotMember).unwrap());

        director.close().await;

        for gate in gates {
            assert!(matches!(*gate.place.read().await, Place::Closed));
        }
        for shard in [leading, following] {
            assert!(!director.contains(shard.shard()));
            let err = director.create(shard.shard()).unwrap_err();
            assert!(matches!(err, ShardError::Closed), "{err}");
        }
    });
}
