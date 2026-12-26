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

//! The tests of the calls that open a shard and move it from one role to the next, and of
//! those that it serves in each.

use std::path::Path;

use oxia_db::INVALID_OFFSET;
use oxia_error::ProtocolError;

use crate::Shard;
use crate::director::tests::{INVALID_NAMESPACE, NAMESPACE, simulate};
use crate::error::ShardError;

/// A shard has its checkpoint and its commit offset in every role.
#[test]
fn test_shards_director_routes_checkpoint_and_commit_offset_to_the_shard() {
    simulate(async |env| {
        // A shard followed here, with no entry yet
        let followed = env.shard(2);
        followed.new_term(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(followed.commit_offset().await.unwrap(), INVALID_OFFSET);
        let checkpoint = followed.checkpoint().await.unwrap();
        checkpoint.snapshot.close().await.unwrap();
        followed
            .with_database(checkpoint.generation, async |_: &Path| {})
            .await
            .unwrap();

        // A shard not hosted here
        let absent = env.shard(3);
        let err = absent.commit_offset().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        let err = absent.checkpoint().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        let err = absent
            .with_database(0, async |_: &Path| {})
            .await
            .unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        assert_eq!(
            ProtocolError::from_status(&err.into()),
            Some(ProtocolError::NodeIsNotMember)
        );

        for shard in [followed, absent] {
            shard.close().await.unwrap();
        }
    });
}

#[test]
fn test_shards_director_open_with_an_invalid_namespace() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.new_term(INVALID_NAMESPACE, 1, None).await.unwrap_err();
        let err = sd.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        sd.new_term(NAMESPACE, 1, None).await.unwrap();
        sd.close().await.unwrap();
    });
}

#[test]
fn test_shards_director_debug() {
    simulate(async |env| {
        let sd = env.shard(1);
        let director = format!("{:?}", env.director);
        assert!(director.contains("ShardHandle { id: 1, .. }"), "{director}");
        sd.close().await.unwrap();
    });
}
