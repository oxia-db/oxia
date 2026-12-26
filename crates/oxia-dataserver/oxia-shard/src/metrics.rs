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

use oxia_metrics::{Unit, UpDownCounter, new_up_down_counter};

use crate::term::Role;

/// How many shards of a data slot lead, and how many follow, which the slots add up, as Go's
/// director counts those of the server. The director owns it, and each shard counts itself.
#[derive(Debug)]
pub(crate) struct DirectorMetrics {
    leaders: UpDownCounter,
    followers: UpDownCounter,
}

impl DirectorMetrics {
    pub(crate) fn new() -> Self {
        let counter = |name, description| new_up_down_counter(name, description, Unit::NONE, &[]);
        DirectorMetrics {
            leaders: counter(
                "oxia_server_leaders_count",
                "The number of leader controller in a dataserver",
            ),
            followers: counter(
                "oxia_server_followers_count",
                "The number of follower controller in a dataserver",
            ),
        }
    }

    /// Where a shard in `role` counts, among the leaders or the followers, as Go's controllers:
    /// one that is open and doesn't lead is a follower.
    pub(crate) fn count_of(&self, role: Role) -> &UpDownCounter {
        match role {
            Role::Leader => &self.leaders,
            Role::NotMember | Role::Fenced | Role::Follower => &self.followers,
        }
    }
}
