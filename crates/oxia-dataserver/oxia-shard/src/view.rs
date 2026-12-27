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

//! What a shard shows to those who don't wait for its changes, and what it has once its files are open.

use std::cell::RefCell;
use std::rc::Rc;

use buffa::EnumValue;
use oxia_async::CancellationToken;
use oxia_db::{INVALID_TERM, Stats};
use oxia_metrics::{
    LatencyHistogram, SyncGauge, Unit, labels_for_shard, new_latency_histogram, new_sync_gauge,
};
use oxia_proto::replication::Feature;
use roble::Fs;

use crate::Shard;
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

/// What a shard has once its files are open, and as they open again after a failure.
pub(crate) struct Opened {
    /// The one of the call that opened them first, where they are.
    pub(crate) namespace: String,
    /// The context of the streams of the clients, as the one of Go's leader controller, in that
    /// of the shard: the streams go on across the terms that this member leads. Once the shard
    /// follows another leader, another takes its place, for the streams of the next time that it leads.
    pub(crate) streams: RefCell<Rc<CancellationToken>>,
    /// The latency of the writes of a leader, from the proposal to the answer.
    pub(crate) write_latency: LatencyHistogram,
    /// The latency of the appends of a follower.
    pub(crate) append_latency: LatencyHistogram,
    /// The checksum of the database, once it applied a control request. In every role, as Go's
    /// controllers: a member that diverges shows in it.
    pub(crate) checksum: SyncGauge,
    /// The CRC of the record of that request in the log.
    pub(crate) wal_checksum: SyncGauge,
}

/// What a shard shows to those who don't wait for its changes: the clients, and who asks for its
/// status.
pub(crate) enum View<F: Fs, R> {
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
        /// The shard counts as a leader for as long as it shows this. It isn't in `serving`, which a call
        /// can hold for longer.
        _counted: CountedLeader,
    },
}

impl<F: Fs, R> Shard<F, R> {
    /// The files are open, in `namespace`. As they open again, all stays as it was.
    pub(crate) fn open_in(&self, namespace: &str) {
        self.inner.opened.get_or_init(|| {
            let labels = labels_for_shard(namespace, self.inner.id);
            Box::new(Opened {
                namespace: namespace.to_owned(),
                streams: RefCell::new(Rc::new(self.inner.tasks.ctx().child_token())),
                write_latency: new_latency_histogram(
                    "oxia_server_leader_write_latency",
                    "Latency for write operations in the leader",
                    &labels,
                ),
                append_latency: new_latency_histogram(
                    "oxia_server_follower_write_latency",
                    "Latency for write operations in the follower",
                    &labels,
                ),
                checksum: new_sync_gauge(
                    "oxia_dataserver_db_checksum_count",
                    "The current DB checksum value",
                    Unit::NONE,
                    &labels,
                ),
                wal_checksum: new_sync_gauge(
                    "oxia_dataserver_wal_checksum_count",
                    "The current WAL checksum value",
                    Unit::NONE,
                    &labels,
                ),
            })
        });
    }

    /// What the shard has once its files opened, or none if they never did.
    pub(crate) fn try_opened(&self) -> Option<&Opened> {
        self.inner.opened.get().map(|opened| &**opened)
    }

    /// What the shard has once its files opened.
    ///
    /// # Panics
    ///
    /// If they never did: only what works on the files asks for it.
    pub(crate) fn opened(&self) -> &Opened {
        let opened = self.try_opened();
        opened.expect("a shard is asked for its namespace, or its metrics, before its files opened")
    }

    /// The namespace of the shard.
    ///
    /// # Panics
    ///
    /// As [`opened`](Self::opened).
    pub(crate) fn namespace(&self) -> &str {
        &self.opened().namespace
    }

    /// Why a change whose context is cancelled waits for another server no longer: the shard
    /// closes, or no one wants the change any more.
    pub(crate) fn interrupted(&self) -> ShardError {
        if self.inner.tasks.is_closing() {
            ShardError::Closed
        } else {
            ShardError::Cancelled
        }
    }

    pub(crate) fn role(&self) -> Role {
        match *self.inner.view.borrow() {
            View::Closed => Role::NotMember,
            View::Member { role, .. } => role,
            View::Leader { .. } => Role::Leader,
        }
    }

    /// The files of the shard are closed.
    pub(crate) fn become_closed(&self) {
        self.inner.view.replace(View::Closed);
    }

    /// The shard has no term yet, and has `log`.
    pub(crate) fn become_not_member(&self, log: LogReader) {
        let (role, term) = (Role::NotMember, INVALID_TERM);
        self.inner.view.replace(View::Member { role, term, log });
    }

    /// The shard is fenced in `term`, with `log`.
    pub(crate) fn become_fenced(&self, term: i64, log: LogReader) {
        let role = Role::Fenced;
        self.inner.view.replace(View::Member { role, term, log });
    }

    /// The shard, which was fenced, has something of the leader of its term, which it follows from now
    /// on.
    pub(crate) fn become_follower(&self) {
        if let View::Member { role, .. } = &mut *self.inner.view.borrow_mut() {
            *role = Role::Follower;
        }
    }

    /// The shard leads, and serves its clients with `serving` from now on.
    pub(crate) fn become_leader_with(&self, serving: Serving<F, R>) {
        self.inner.view.replace(View::Leader {
            serving: Rc::new(serving),
            _counted: self.inner.leaders.count_one(),
        });
    }

    /// The leader refuses the writes of its clients from now on if `frozen`, for a split, or takes
    /// them again.
    pub(crate) fn set_frozen(&self, frozen: bool) {
        if let View::Leader { serving, .. } = &*self.inner.view.borrow() {
            serving.is_frozen.set(frozen);
        }
    }
}

impl<F: Fs + 'static, R: 'static> Shard<F, R> {
    /// The status of the shard, without the statistics of its database, which take a while.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotMember`]: the files of the shard aren't open.
    pub(crate) fn status(&self) -> Result<ShardStatus, ShardError> {
        match &*self.inner.view.borrow() {
            View::Closed => Err(ShardError::NotMember),
            View::Member { role, term, log } => Ok(ShardStatus {
                term: *term,
                role: *role,
                head_offset: log.next_offset() - 1,
                commit_offset: log.applied_offset(),
                // Only a leader reports them
                stats: None,
                term_features: None,
            }),
            View::Leader { serving, .. } => Ok(serving.status()),
        }
    }

    /// What the leader of the shard serves its clients with. A read goes on with it while the shard
    /// changes, and may hold it while it waits for the disk: the files close after the read. What
    /// waits for anything else takes the part that it needs first, as the files would wait for it too.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the shard is closed, or closes.
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    pub(crate) fn leader(&self) -> Result<Rc<Serving<F, R>>, ShardError> {
        if self.inner.tasks.is_closing() {
            return Err(ShardError::Closed);
        }
        match &*self.inner.view.borrow() {
            View::Leader { serving, .. } => Ok(Rc::clone(serving)),
            // With the role of the shard, which tells the client where to go
            _ => Err(ShardError::NotLeader { role: self.role() }),
        }
    }

    /// The [leader](Self::leader), for a call that writes. A client whose writes are frozen hears so
    /// at once: the answer of the quorum would come after those to its writes before it, which may
    /// wait for a majority until the term ends.
    ///
    /// # Errors
    ///
    /// Those of [`leader`](Self::leader), also while the writes are frozen.
    pub(crate) fn writer(&self) -> Result<Rc<Serving<F, R>>, ShardError> {
        let leader = self.leader()?;
        if leader.is_frozen.get() {
            return Err(ShardError::NotLeader { role: Role::Leader });
        }
        Ok(leader)
    }
}

#[cfg(test)]
#[path = "test/view.rs"]
mod tests;
