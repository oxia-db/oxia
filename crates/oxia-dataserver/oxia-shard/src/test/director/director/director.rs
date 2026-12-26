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

use super::fixtures::{NAMESPACE, lead, simulate};
use crate::ShardDirector;
use crate::error::ShardError;

/// The slot runs a shard once: it stays as its calls left it.
#[test]
fn test_shard_director_create_keeps_the_shard() {
    simulate(async |env| {
        let director = &env.director;
        assert!(director.get(1).is_none());
        let shard = director.create(1).unwrap();
        assert_eq!(shard.id(), 1);
        assert!(director.get(2).is_none());

        shard.new_term(NAMESPACE, 3, None).await.unwrap();
        for same in [director.get(1).unwrap(), director.create(1).unwrap()] {
            assert_eq!(same.get_status().await.unwrap().term, 3);
        }
        director.close().await;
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

        assert_eq!(director.removed(), 0);
        director.remove(1);
        assert_eq!(director.removed(), 1);
        assert!(director.get(1).is_none());

        let new = director.create(1).unwrap();
        new.open(NAMESPACE, None).await.unwrap();
        let err = deleted.open(NAMESPACE, None).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        assert!(!director.is_closed());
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
        assert!(!director.is_closed());

        // The second time does nothing
        for _ in 0..2 {
            director.close().await;
            assert!(director.is_closed());
            for shard in [&leading, &following, &unopened] {
                let here = director.get(shard.id()).unwrap();
                for err in [
                    here.get_status().await.unwrap_err(),
                    here.open(NAMESPACE, None).await.unwrap_err(),
                    here.freeze(1, true).await.unwrap_err(),
                    here.reader().await.unwrap_err(),
                ] {
                    assert!(matches!(err, ShardError::Closed), "{err}");
                }
            }
            for id in 1..=4 {
                let err = director.create(id).unwrap_err();
                assert!(matches!(err, ShardError::Closed), "{err}");
            }
            assert!(director.get(4).is_none());
        }
    });
}
