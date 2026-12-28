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

//! How many shards of a data slot lead, and how many don't.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use oxia_metrics::{Unit, UpDownCounter, new_up_down_counter};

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
}

/// How many shards of a data slot lead, and how many are open and don't: those count as followers, as Go's
/// controllers do.
#[derive(Debug)]
pub(crate) struct RoleCounts {
    /// For the slots, which place a new shard by it.
    pub(crate) leaders: LeaderCount,
    /// For the metrics, which add up the slots, as Go's director counts the shards of the server.
    leaders_count: UpDownCounter,
    followers_count: UpDownCounter,
}

impl RoleCounts {
    /// None of any role yet. Those that lead count in `leaders` too.
    pub(crate) fn new(leaders: LeaderCount) -> Self {
        let counter = |name, description| new_up_down_counter(name, description, Unit::NONE, &[]);
        RoleCounts {
            leaders,
            leaders_count: counter(
                "oxia_server_leaders_count",
                "The number of leader controller in a dataserver",
            ),
            followers_count: counter(
                "oxia_server_followers_count",
                "The number of follower controller in a dataserver",
            ),
        }
    }

    /// A shard, which leads if that says so, goes from `before` to `after`, or none while its files aren't open.
    pub(crate) fn change(&self, before: Option<bool>, after: Option<bool>) {
        match after {
            None => {}
            Some(true) => {
                self.leaders.0.fetch_add(1, Ordering::Relaxed);
                self.leaders_count.inc();
            }
            Some(false) => self.followers_count.inc(),
        }
        match before {
            None => {}
            Some(true) => {
                self.leaders.0.fetch_sub(1, Ordering::Relaxed);
                self.leaders_count.dec();
            }
            Some(false) => self.followers_count.dec(),
        }
    }
}
