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

//! What a shard publishes, for the calls that don't wait for its changes.

use std::cell::RefCell;

use crate::Role;

/// What a shard publishes, for the calls that don't wait for its changes: so far, its role.
///
/// The roles own it, one at a time, through their [`ShardEnv`](super::ShardEnv). Each publishes
/// itself as it starts, and stays there until the next one does.
pub(crate) struct Published(RefCell<Seen>);

/// What the calls see.
enum Seen {
    /// The files of the shard aren't open: it has no member here.
    Closed,
    /// A member that doesn't lead.
    Member { role: Role },
}

impl Default for Published {
    /// Of a shard that no call opened.
    fn default() -> Self {
        Published(RefCell::new(Seen::Closed))
    }
}

impl Published {
    /// The shard has `role`, which isn't the leader's.
    pub(crate) fn join(&self, role: Role) {
        self.0.replace(Seen::Member { role });
    }

    /// The member has something of the leader of its term, which it follows from now on.
    pub(crate) fn follow(&self) {
        if let Seen::Member { role, .. } = &mut *self.0.borrow_mut() {
            *role = Role::Follower;
        }
    }

    pub(crate) fn role(&self) -> Role {
        match *self.0.borrow() {
            Seen::Closed => Role::NotMember,
            Seen::Member { role, .. } => role,
        }
    }
}

#[cfg(test)]
#[path = "../test/shard/published.rs"]
mod tests;
