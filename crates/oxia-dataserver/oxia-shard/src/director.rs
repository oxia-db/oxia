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

//! What the director of a data slot counts.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// How many shards of a data slot lead now. The clones share the count, which any thread can read:
/// the metrics only go out.
#[derive(Debug, Clone, Default)]
pub struct LeaderCount(Arc<AtomicUsize>);

impl LeaderCount {
    /// The number of shards that lead.
    #[must_use]
    pub fn get(&self) -> usize {
        // Relaxed: it guards no other data
        self.0.load(Ordering::Relaxed)
    }

    /// Counts one more shard, until what this returns is dropped.
    pub(crate) fn count_one(&self) -> CountedLeader {
        self.0.fetch_add(1, Ordering::Relaxed);
        CountedLeader(self.clone())
    }
}

/// Has a shard count among the leaders of its slot until it is dropped, so that the count is right
/// however the shard stops leading.
pub(crate) struct CountedLeader(LeaderCount);

impl Drop for CountedLeader {
    fn drop(&mut self) {
        let LeaderCount(count) = &self.0;
        count.fetch_sub(1, Ordering::Relaxed);
    }
}
