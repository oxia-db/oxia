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

//! The tests of the calls that open a shard and move it from one role to the next.

use crate::Shard;
use crate::director::tests::{INVALID_NAMESPACE, NAMESPACE, simulate};
use crate::error::ShardError;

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
