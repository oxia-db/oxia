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

//! A set of small indexes, from `bitset.go`: the cursors of the followers that
//! acknowledged an entry.

/// The number of indexes that a [`BitSet`] holds, as Go's `MaxBitSetSize`.
pub(super) const MAX_BIT_SET_SIZE: usize = 16;

/// A set of indexes below [`MAX_BIT_SET_SIZE`], as Go's `BitSet`.
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct BitSet(u16);

impl BitSet {
    /// The number of indexes in the set.
    pub(super) fn count(self) -> u32 {
        self.0.count_ones()
    }

    /// Adds `index` to the set.
    ///
    /// # Panics
    ///
    /// If `index` is not below [`MAX_BIT_SET_SIZE`], as Go's `Set`.
    pub(super) fn set(&mut self, index: usize) {
        assert!(index < MAX_BIT_SET_SIZE, "invalid index: {index}");
        self.0 |= 1 << index;
    }
}

#[cfg(test)]
#[path = "../../test/controller/lead/bitset.rs"]
mod tests;
