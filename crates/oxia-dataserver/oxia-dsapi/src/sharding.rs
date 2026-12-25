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

//! The shards of a namespace, from `oxiad/common/sharding`.
//!
//! Not ported yet: `Candidates`, which only the elections of the coordinator
//! use.

/// A shard, and the range of the hashes of the keys that it holds, as Go's
/// `Shard`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shard {
    /// The id of the shard.
    pub id: i64,
    /// The first hash of the range.
    pub min: u32,
    /// The last hash of the range, included.
    pub max: u32,
}

/// The `num_shards` shards of a namespace, numbered from `base_id`, as Go's
/// `GenerateShards`: each holds a range of the same size, but the last one,
/// which ends at the last hash.
///
/// The ranges are computed as Go's, with its `uint32` arithmetic, which
/// wraps: with one shard, the size of a range wraps to 0, and the shard holds
/// every hash all the same.
///
/// # Panics
///
/// If `num_shards` is 0, as Go's division by zero.
#[must_use]
pub fn generate_shards(base_id: i64, num_shards: u32) -> Vec<Shard> {
    let size = (u32::MAX / num_shards).wrapping_add(1);
    (0..num_shards)
        .map(|i| {
            let min = i.wrapping_mul(size);
            let max = if i == num_shards - 1 {
                u32::MAX
            } else {
                min.wrapping_add(size).wrapping_sub(1)
            };
            Shard {
                id: base_id + i64::from(i),
                min,
                max,
            }
        })
        .collect()
}

#[cfg(test)]
#[path = "test/sharding.rs"]
mod tests;
