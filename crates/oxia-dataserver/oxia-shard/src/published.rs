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

//! What a shard publishes, for the calls that don't wait for its changes: its role, its status, and
//! what its leader serves the clients with.

use std::cell::RefCell;
use std::rc::Rc;

use buffa::EnumValue;
use oxia_db::Stats;
#[cfg(any(test, feature = "test-util"))]
use oxia_db::WeakDbReader;
use oxia_proto::replication::Feature;
use roble::Fs;

use crate::director::CountedLeader;
use crate::error::ShardError;
use crate::state::leader::Serving;
use crate::storage::log::LogReader;

/// The role of a shard on this server, as Go's serving status.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// The shard has no term: its database recorded none, or it closed.
    NotMember,
    /// The shard is fenced in its term: it neither leads nor follows yet.
    Fenced,
    /// The shard follows the leader of its term.
    Follower,
    /// The shard leads its term.
    Leader,
}

/// The status of a shard.
#[derive(Clone, Debug, PartialEq)]
pub struct ShardStatus {
    /// The term of the shard.
    pub term: i64,
    /// The role of the shard in its term.
    pub role: Role,
    /// The offset of the last entry of the log: appended by a follower, synced
    /// by a leader.
    pub head_offset: i64,
    /// The offset of the last entry committed.
    pub commit_offset: i64,
    /// The statistics of the database, which only a leader with a database
    /// reports.
    pub stats: Option<Stats>,
    /// The features pinned by the term, which only a leader reports.
    pub term_features: Option<Vec<EnumValue<Feature>>>,
}

/// What a shard publishes, for the calls that don't wait for its changes: its status, for the
/// coordinator, and what its leader serves the clients with.
///
/// The roles own it, one at a time, through their [`ShardEnv`](crate::env::ShardEnv). Each publishes
/// itself as it starts, and stays there until the next one does: the status of a shard that
/// changes is the one from before the change. A leader is the exception. It withdraws before
/// anything else as it stops, for its clients, and for a coordinator that checks that the shard
/// has one. A shard that is deleted says so before its files go. The
/// [`LocalShard`](crate::LocalShard) reads it, and closes it as its last holder goes.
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
    Leader {
        serving: Rc<Serving<F, R>>,
        /// The shard counts as a leader for as long as it publishes this. It isn't in `serving`, which
        /// a call can hold for longer.
        _counted: CountedLeader,
    },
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
    /// The shard leads, and serves its clients with `serving` from now on. It is `counted` among the
    /// leaders until it withdraws.
    pub(crate) fn lead(&self, serving: Serving<F, R>, counted: CountedLeader) {
        self.seen.replace(Seen::Leader {
            serving: Rc::new(serving),
            _counted: counted,
        });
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
        if let Seen::Leader { serving, .. } = &*self.seen.borrow() {
            serving.is_frozen.set(frozen);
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
            Seen::Leader { .. } => Role::Leader,
        }
    }

    /// What the leader serves its clients with.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`], with the role of the shard, which tells the client where to go.
    pub(crate) fn leader(&self) -> Result<Rc<Serving<F, R>>, ShardError> {
        match &*self.seen.borrow() {
            Seen::Leader { serving, .. } => Ok(Rc::clone(serving)),
            _ => Err(ShardError::NotLeader { role: self.role() }),
        }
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
            Seen::Leader { serving, .. } => Ok(serving.status()),
        }
    }
}

#[cfg(test)]
#[path = "test/published.rs"]
mod tests;
