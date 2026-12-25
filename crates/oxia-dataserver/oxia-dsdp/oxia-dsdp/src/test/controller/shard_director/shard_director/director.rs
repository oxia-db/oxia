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

use std::rc::Rc;

use super::fixtures::{NAMESPACE, lead, simulate};
use crate::error::ShardError;

#[test]
fn test_shard_director_makes_a_shard_once() {
    simulate(async |env| {
        let director = &env.director;
        assert!(director.get(1).is_none());
        let err = director.opened(1).unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");

        let made = director.get_or_create(1).unwrap();
        assert_eq!(made.shard(), 1);
        assert!(Rc::ptr_eq(&made, &director.get_or_create(1).unwrap()));
        assert!(Rc::ptr_eq(&made, &director.get(1).unwrap()));
        assert!(Rc::ptr_eq(&made, &director.opened(1).unwrap()));
        assert!(director.get(2).is_none());
    });
}

#[test]
fn test_shard_director_leader() {
    simulate(async |env| {
        let director = &env.director;
        let err = director.leader(1).unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");

        let shard = director.get_or_create(1).unwrap();
        assert!(Rc::ptr_eq(&shard, &director.leader(1).unwrap()));
        assert!(Rc::ptr_eq(&shard, &director.all_shards()[0]));
        director.close().await;
    });
}

/// A deleted shard stays, and refuses its calls, until the director forgets
/// it. The next one of its id is a new one.
#[test]
fn test_shard_director_remove_forgets_a_deleted_shard() {
    simulate(async |env| {
        let director = &env.director;
        let shard = director.get_or_create(1).unwrap();
        shard.open(NAMESPACE, None).await.unwrap();
        shard.delete(NAMESPACE, -1).await.unwrap();
        assert!(Rc::ptr_eq(&shard, &director.get(1).unwrap()));
        let err = director.leader(1).unwrap().get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");

        assert_eq!(director.deleted(), 0);
        director.remove(1);
        assert_eq!(director.deleted(), 1);
        assert!(director.get(1).is_none());
        let err = director.leader(1).unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");

        let made = director.get_or_create(1).unwrap();
        assert!(!Rc::ptr_eq(&shard, &made));
        made.open(NAMESPACE, None).await.unwrap();
        director.close().await;
    });
}

#[test]
fn test_shard_director_close_closes_the_shards() {
    simulate(async |env| {
        let director = &env.director;
        let leading = lead(&env, 1, 1, None).await;
        let following = director.get_or_create(2).unwrap();
        following.open(NAMESPACE, None).await.unwrap();
        assert_eq!(director.all_shards().len(), 2);

        director.close().await;

        for shard in [leading, following] {
            let err = shard.get_status().await.unwrap_err();
            assert!(matches!(err, ShardError::Closed), "{err}");
        }
        assert!(director.all_shards().is_empty());
        assert!(director.get(1).is_none());
        assert!(director.get_or_create(1).is_none());
        let err = director.leader(1).unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = director.opened(1).unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    });
}
