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

use super::*;

/// The assignments of a server without a coordinator: its shards share the hashes out, and none has a
/// leader.
#[test]
fn test_generate_assignments() {
    let generated = generate_assignments(2, KeySortingType::HIERARCHICAL);

    assert!(generated.allowed_authorities.is_empty());
    assert_eq!(generated.namespaces.len(), 1);
    let namespace = &generated.namespaces[DEFAULT_NAMESPACE];
    assert_eq!(namespace.shard_key_router, ShardKeyRouter::XXHASH3);
    let key_sorting = KeySortingType::HIERARCHICAL.to_key_sorting();
    assert_eq!(namespace.key_sorting, key_sorting);
    let shard = |shard, min_hash_inclusive, max_hash_inclusive| ShardAssignment {
        shard,
        shard_boundaries: Some(
            Int32HashRange {
                min_hash_inclusive,
                max_hash_inclusive,
                ..Default::default()
            }
            .into(),
        ),
        ..Default::default()
    };
    let expected = [
        shard(0, 0, 2_147_483_647),
        shard(1, 2_147_483_648, u32::MAX),
    ];
    assert_eq!(namespace.assignments, expected);
}
