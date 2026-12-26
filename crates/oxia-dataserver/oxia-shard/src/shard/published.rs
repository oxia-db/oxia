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

//! What a shard publishes for its clients, who don't wait for its changes.

use std::cell::RefCell;

use roble::Fs;

use crate::Role;
use crate::error::ShardError;
use crate::leader::Serving;

/// What a shard publishes for its clients, who don't wait for its changes.
///
/// The roles own it, one at a time, through their [`ShardEnv`](super::ShardEnv): each publishes
/// itself as it starts, and a leader withdraws before anything else as it stops. The
/// [`Shard`](super::Shard) only reads it.
pub(crate) struct Published<F: Fs, R>(RefCell<Seen<F, R>>);

/// What the clients see.
enum Seen<F: Fs, R> {
    /// The shard leads, and serves them with this.
    Leader(Serving<F, R>),
    /// The shard has this role, which tells them where to go.
    NotLeader(Role),
}

impl<F: Fs, R> Default for Published<F, R> {
    /// Of a shard that no call opened: it has no member here.
    fn default() -> Self {
        Published(RefCell::new(Seen::NotLeader(Role::NotMember)))
    }
}

impl<F: Fs, R> Published<F, R> {
    /// The shard leads, and serves its clients with `serving` from now on.
    pub(crate) fn lead(&self, serving: Serving<F, R>) {
        self.0.replace(Seen::Leader(serving));
    }

    /// The shard has `role`, which isn't the leader's.
    pub(crate) fn set_role(&self, role: Role) {
        self.0.replace(Seen::NotLeader(role));
    }

    pub(crate) fn role(&self) -> Role {
        match *self.0.borrow() {
            Seen::Leader(_) => Role::Leader,
            Seen::NotLeader(role) => role,
        }
    }

    /// What `take` takes of what the leader serves its clients with. The call goes on with it
    /// while the shard changes.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`], with the role of the shard.
    pub(crate) fn ask_leader<T>(
        &self,
        take: impl FnOnce(&Serving<F, R>) -> T,
    ) -> Result<T, ShardError> {
        match &*self.0.borrow() {
            Seen::Leader(serving) => Ok(take(serving)),
            Seen::NotLeader(role) => Err(ShardError::NotLeader { role: *role }),
        }
    }
}
