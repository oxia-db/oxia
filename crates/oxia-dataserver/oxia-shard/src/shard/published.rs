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

#[cfg(any(test, feature = "test-util"))]
use oxia_db::WeakDbReader;
use roble::Fs;

use crate::error::ShardError;
use crate::leader::Serving;
use crate::log::LogReader;
use crate::{Role, ShardStatus};

/// What a shard publishes, for the calls that don't wait for its changes: its status, for the
/// coordinator, and what its leader serves the clients with.
///
/// The roles own it, one at a time, through their [`ShardEnv`](super::ShardEnv). Each publishes
/// itself as it starts, and stays there until the next one does: the status of a shard that
/// changes is the one from before the change. A leader is the exception. It withdraws before
/// anything else as it stops, for its clients, and for a coordinator that checks that the shard
/// has one. A shard that is deleted says so before its files go. The
/// [`ShardHandle`](super::ShardHandle) reads it, and closes it with the last handle.
pub(crate) struct Published<F: Fs, R> {
    seen: RefCell<Seen<F, R>>,
    /// The database and the log of the last role that started, for the tests, which look at them in
    /// any role.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) replica: RefCell<Option<(WeakDbReader<F>, LogReader)>>,
}

/// What the calls see.
enum Seen<F: Fs, R> {
    /// The files of the shard aren't open: it has no member here.
    Closed,
    /// A member that doesn't lead, with its log.
    Member {
        role: Role,
        term: i64,
        log: LogReader,
    },
    /// The leader, which serves the clients.
    Leader(Serving<F, R>),
}

impl<F: Fs, R> Default for Published<F, R> {
    /// Of a shard that no call opened.
    fn default() -> Self {
        Published {
            seen: RefCell::new(Seen::Closed),
            #[cfg(any(test, feature = "test-util"))]
            replica: RefCell::default(),
        }
    }
}

impl<F: Fs, R> Published<F, R> {
    /// The shard leads, and serves its clients with `serving` from now on.
    pub(crate) fn lead(&self, serving: Serving<F, R>) {
        self.seen.replace(Seen::Leader(serving));
    }

    /// The shard has `role` in `term`, which isn't the leader's, with `log`.
    pub(crate) fn join(&self, role: Role, term: i64, log: LogReader) {
        self.seen.replace(Seen::Member { role, term, log });
    }

    /// The member has something of the leader of its term, which it follows from now on.
    pub(crate) fn follow(&self) {
        if let Seen::Member { role, .. } = &mut *self.seen.borrow_mut() {
            *role = Role::Follower;
        }
    }

    /// The leader refuses the writes of its clients from now on if `frozen`, for a split, or takes
    /// them again.
    pub(crate) fn freeze(&self, frozen: bool) {
        if let Seen::Leader(serving) = &mut *self.seen.borrow_mut() {
            serving.is_frozen = frozen;
        }
    }

    /// The files of the shard are closed.
    pub(crate) fn close(&self) {
        self.seen.replace(Seen::Closed);
    }

    pub(crate) fn role(&self) -> Role {
        match *self.seen.borrow() {
            Seen::Closed => Role::NotMember,
            Seen::Member { role, .. } => role,
            Seen::Leader(_) => Role::Leader,
        }
    }

    /// What `take` takes of what the leader serves its clients with. The call goes on with it
    /// while the shard changes.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`], with the role of the shard, which tells the client where to go.
    pub(crate) fn ask_leader<T>(
        &self,
        take: impl FnOnce(&Serving<F, R>) -> T,
    ) -> Result<T, ShardError> {
        if let Seen::Leader(serving) = &*self.seen.borrow() {
            return Ok(take(serving));
        }
        Err(ShardError::NotLeader { role: self.role() })
    }

    /// As [`ask_leader`](Self::ask_leader), for a call that writes. A client whose writes are frozen
    /// hears so at once: the answer of the quorum would come after those to its writes before it,
    /// which may wait for a majority until the term ends.
    ///
    /// # Errors
    ///
    /// Those of [`ask_leader`](Self::ask_leader), also while the writes are frozen.
    pub(crate) fn ask_writer<T>(
        &self,
        take: impl FnOnce(&Serving<F, R>) -> T,
    ) -> Result<T, ShardError> {
        self.ask_leader(|serving| (!serving.is_frozen).then(|| take(serving)))?
            .ok_or(ShardError::NotLeader { role: Role::Leader })
    }
}

impl<F: Fs + 'static, R: 'static> Published<F, R> {
    /// The status of the shard, without the statistics of its database, which take a while.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotMember`]: the files of the shard aren't open.
    pub(crate) fn status(&self) -> Result<ShardStatus, ShardError> {
        match &*self.seen.borrow() {
            Seen::Closed => Err(ShardError::NotMember),
            Seen::Member { role, term, log } => Ok(ShardStatus {
                term: *term,
                role: *role,
                head_offset: log.next_offset() - 1,
                commit_offset: log.applied_offset(),
                // Only a leader reports them
                stats: None,
                term_features: None,
            }),
            Seen::Leader(serving) => Ok(serving.status()),
        }
    }
}

#[cfg(test)]
#[path = "../test/shard/published.rs"]
mod tests;
