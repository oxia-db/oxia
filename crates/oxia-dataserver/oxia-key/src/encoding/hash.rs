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

//! The hash of the keys, as `common/hash` is in Go.

use twox_hash::XxHash3_64;

/// The hash of `key` that places it in a shard, as Go's `Xxh332`: the low 32
/// bits of its 64-bit XXH3.
#[must_use]
pub fn xxh332(key: &[u8]) -> u32 {
    XxHash3_64::oneshot(key) as u32
}

#[cfg(test)]
#[path = "../test/encoding/hash.rs"]
mod tests;
