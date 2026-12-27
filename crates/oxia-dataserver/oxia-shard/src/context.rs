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

//! What the parts of a shard share, and what they show of it to those who don't wait for its changes.

use std::cell::{Cell, OnceCell, RefCell};
use std::rc::Rc;

use buffa::EnumValue;
use oxia_async::{CancellationToken, Tasks};
#[cfg(any(test, feature = "test-util"))]
use oxia_db::WeakDbReader;
use oxia_db::{INVALID_TERM, Stats};
use oxia_metrics::{
    LatencyHistogram, SyncGauge, Unit, labels_for_shard, new_latency_histogram, new_sync_gauge,
};
use oxia_proto::replication::Feature;
use roble::Fs;

use crate::director::CountedLeader;
use crate::error::ShardError;
use crate::state::leader::Serving;
use crate::storage::log::LogReader;
use crate::{DirectorConfig, LeaderCount};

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

/// What the parts of a shard share: its event loop, its state, and all that this has.
///
/// It is apart from the [`Shard`](crate::Shard), as the coroutines of the shard hold it, and would
/// keep the shard for ever if they held that one.
pub(crate) struct ShardContext<F: Fs, R> {
    pub(crate) id: i64,
    /// The configuration of its director.
    pub(crate) config: Rc<DirectorConfig<F, R>>,
    /// The event loop. The context is the parent of those of the parts: once it is cancelled, the shard
    /// is closed, or closes. It answers no call from then on: another member may lead it since, and what
    /// this one has is then old.
    ///
    /// Only [`Shard::close`](crate::Shard::close) waits for their end: a part that did would wait for the
    /// loop, which waits for the part.
    pub(crate) tasks: Tasks,
    /// What the shard shows. A change of it leaves the one from before until its next state begins. A
    /// leader is the exception: it takes its own down before anything else as it stops, for its
    /// clients, and for a coordinator that checks that the shard has one.
    ///
    /// The leader's has a handle on the quorum, which has one on this: the shard takes it down as its
    /// last holder goes.
    pub(crate) view: RefCell<View<F, R>>,
    /// How the files closed, for the first who closes the shard. The loop sets it as the last that it
    /// does: until then, and if it panics, it is [`ShardError::Closed`].
    pub(crate) closed: Cell<Result<(), ShardError>>,
    /// Counts the shards of the slot that lead.
    leaders: LeaderCount,
    /// Empty until the files open for the first time. In a box, for a shard at rest to be small.
    opened: OnceCell<Box<Opened>>,
    /// The database and the log since the files opened last, for the tests, which look at them in any
    /// role.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) files: RefCell<Option<(WeakDbReader<F>, LogReader)>>,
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

impl<F: Fs, R> ShardContext<F, R> {
    /// The one of the shard `id` of the director of `config`, in the context `ctx`. Its files aren't
    /// open.
    pub(crate) fn new(
        ctx: CancellationToken,
        id: i64,
        config: Rc<DirectorConfig<F, R>>,
        leaders: LeaderCount,
    ) -> Self {
        ShardContext {
            id,
            config,
            tasks: Tasks::new(ctx),
            view: RefCell::new(View::Closed),
            closed: Cell::new(Err(ShardError::Closed)),
            leaders,
            opened: OnceCell::new(),
            #[cfg(any(test, feature = "test-util"))]
            files: RefCell::default(),
        }
    }

    /// The files are open, in `namespace`. As they open again, all stays as it was.
    pub(crate) fn open_in(&self, namespace: &str) {
        self.opened.get_or_init(|| {
            let labels = labels_for_shard(namespace, self.id);
            Box::new(Opened {
                namespace: namespace.to_owned(),
                streams: RefCell::new(Rc::new(self.tasks.ctx().child_token())),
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
        self.opened.get().map(|opened| &**opened)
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
        if self.tasks.is_closing() {
            ShardError::Closed
        } else {
            ShardError::Cancelled
        }
    }

    pub(crate) fn role(&self) -> Role {
        match *self.view.borrow() {
            View::Closed => Role::NotMember,
            View::Member { role, .. } => role,
            View::Leader { .. } => Role::Leader,
        }
    }

    /// The files of the shard are closed.
    pub(crate) fn become_closed(&self) {
        self.view.replace(View::Closed);
    }

    /// The shard has no term yet, and has `log`.
    pub(crate) fn become_not_member(&self, log: LogReader) {
        let (role, term) = (Role::NotMember, INVALID_TERM);
        self.view.replace(View::Member { role, term, log });
    }

    /// The shard is fenced in `term`, with `log`.
    pub(crate) fn become_fenced(&self, term: i64, log: LogReader) {
        let role = Role::Fenced;
        self.view.replace(View::Member { role, term, log });
    }

    /// The shard, which was fenced, has something of the leader of its term, which it follows from now
    /// on.
    pub(crate) fn become_follower(&self) {
        if let View::Member { role, .. } = &mut *self.view.borrow_mut() {
            *role = Role::Follower;
        }
    }

    /// The shard leads, and serves its clients with `serving` from now on.
    pub(crate) fn become_leader(&self, serving: Serving<F, R>) {
        self.view.replace(View::Leader {
            serving: Rc::new(serving),
            _counted: self.leaders.count_one(),
        });
    }

    /// The leader refuses the writes of its clients from now on if `frozen`, for a split, or takes
    /// them again.
    pub(crate) fn freeze(&self, frozen: bool) {
        if let View::Leader { serving, .. } = &*self.view.borrow() {
            serving.is_frozen.set(frozen);
        }
    }
}

impl<F: Fs + 'static, R: 'static> ShardContext<F, R> {
    /// The status of the shard, without the statistics of its database, which take a while.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotMember`]: the files of the shard aren't open.
    pub(crate) fn status(&self) -> Result<ShardStatus, ShardError> {
        match &*self.view.borrow() {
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
}

#[cfg(test)]
#[path = "test/context.rs"]
mod tests;
