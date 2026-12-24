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

//! The leader controller's state, and how it opens.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use oxia_checksum::Checksum;
use oxia_key::compare::Encoder;
use oxia_metrics::{
    KeyValue, LatencyHistogram, SyncGauge, Unit, labels_for_shard, new_latency_histogram,
    new_sync_gauge,
};
use oxia_proto::replication::{EntryId, Feature};
use oxia_rt::{JoinHandle, Runtime};
use roble::Fs;
use tokio::sync::{Mutex, RwLock};

use super::apply::Proposals;
use super::log::{DbFlush, invalid_entry_id};
use super::read::Reads;
use crate::controller::lead::follower_cursor::FollowerCursor;
use crate::controller::lead::quorum_ack_tracker::QuorumAckTracker;
use crate::controller::lead::session_manager::Sessions;
use crate::controller::term::Role;
use crate::error::LeaderError;
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::wal::{self, LogStart, ShardHooks, WalFailure, WalOptions, commit_watch};
use fanwal::{Buffer, CommitWatch, Log};
use oxia_db::{Checkpoint, Db, INVALID_TERM, TermOptions, kvstore};

/// The value of a log entry with no operation: a write request without any,
/// which only advances the commit offset, as Go's `NoOpValue`. A leader appends
/// one for its term, to commit the entries of the earlier terms.
pub(super) const NO_OP_VALUE: &[u8] = &[0x0a, 0x02, 0x0a, 0x00];

/// The deletions of the ephemeral records whose session is gone that a new
/// leader proposes in one entry, as Go's `orphanedEphemeralsBatchSize`.
pub(super) const ORPHANED_EPHEMERALS_BATCH_SIZE: usize = 1000;

/// The leader of a shard, as Go's `leaderController`: it opens the shard's
/// database and log, takes the terms that the coordinator gives it, and leads
/// the shard once it is told to.
///
/// It owns the database and the log. A change of term or of role closes its
/// gate, `role`, which the requests will pass, and waits for the ones already
/// past it: it is the only thing in a shard that plays the part of a lock
/// (`docs/rust/2-architecture.md` §3.2).
///
/// Its writes are proposed one at a time: each takes the next offset, and is
/// appended to the log, which writes the entries appended meanwhile together. A
/// task waits for them to be durable, in their order, and queues them for the
/// task that applies the committed entries. If an append fails, as when the
/// disk is full, the log drops the entries appended after it, which the clients
/// write again: the log gives the offsets in the order of the appends, and an
/// entry holds its own.
///
/// An entry that fails to apply, as the store fails, is applied again from the
/// log until it is, or the term ends: the next entries wait for it.
///
/// A split child that holds records outside its hash range deletes them once it
/// leads (`split_deferred_filter`).
#[derive(Debug)]
pub struct LeaderController<F: Fs, R> {
    /// The controller itself, which the expiry task of the sessions and the
    /// deletion of the records outside the hash range of a split child hold.
    pub(super) this: Weak<Self>,
    pub(super) namespace: String,
    pub(super) shard: i64,
    pub(super) runtime: Runtime,
    /// The calls to the followers.
    pub(super) rpc: Rc<R>,
    kv_factory: Rc<kvstore::Factory<F>>,
    /// The database, until the shard closes.
    pub(super) db: RefCell<Option<Rc<Db<F>>>>,
    pub(super) wal: Log,
    /// The offset that the database applied, which the log trims up to.
    pub(super) applied: CommitWatch,
    /// The offset that a quorum committed, below which the log never drops an
    /// entry.
    pub(super) quorum: CommitWatch,
    /// Why the log stopped, if it did, which its hooks record.
    pub(super) wal_failure: WalFailure,
    /// The size of the largest entry, encoded, that the log appends.
    pub(super) max_entry_size: usize,
    /// The buffer that the proposals encode their entries in.
    pub(super) encoded: RefCell<Vec<u8>>,
    /// The offset of the last entry applied to the database, which the log
    /// trims up to.
    pub(super) applied_offset: Rc<Cell<i64>>,
    /// The gate of the changes of term and of role.
    pub(super) role: RwLock<()>,
    /// The turn of the proposals, which take their offsets and are appended to
    /// the log one at a time, as Go's `proposeMu`.
    pub(super) proposing: Mutex<()>,
    /// The reads in flight, which the close waits for.
    pub(super) reads: Reads,
    /// What the changes of term and of role change. No borrow of it is held
    /// across a wait.
    pub(super) state: RefCell<State>,
    pub(super) metrics: Rc<Metrics>,
}

/// What a leader records of its writes and of its checksums, as Go's
/// `leaderController`: a replica that diverges shows in the checksums.
#[derive(Debug)]
pub(super) struct Metrics {
    pub(super) write_latency: LatencyHistogram,
    checksum: SyncGauge,
    wal_checksum: SyncGauge,
}

impl Metrics {
    fn new(namespace: &str, shard: i64) -> Self {
        let labels = labels_for_shard(namespace, shard);
        Metrics {
            write_latency: new_latency_histogram(
                "oxia_server_leader_write_latency",
                "Latency for write operations in the leader",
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
        }
    }

    /// Records the checksum of the database once it applied a control
    /// request, and the CRC of the request's record in the log.
    pub(super) fn record_checksums(&self, checksum: Checksum, entry_crc: u32) {
        self.checksum.record(i64::from(checksum.0));
        self.wal_checksum.record(i64::from(entry_crc));
    }
}
#[derive(Debug)]
pub(super) struct State {
    pub(super) role: Role,
    pub(super) term: i64,
    pub(super) term_options: TermOptions,
    pub(super) replication_factor: u32,
    /// The head of the log when the shard started to lead the term, which the
    /// truncation of the followers compares theirs with.
    pub(super) leader_election_head_entry_id: EntryId,
    /// The cursors of the followers of the term, by name: the leader closes
    /// them in this order.
    pub(super) followers: BTreeMap<String, FollowerCursor>,
    /// The cursors of the observers of the term, such as the members of a
    /// split child, by the name of the observer and its shard, as Go's
    /// `observers`, closed in this order.
    pub(super) observers: BTreeMap<String, FollowerCursor>,
    /// What leads the term, while the shard leads it.
    pub(super) leading: Option<Leading>,
    /// Whether the leader refuses the new proposals, for a split, until a
    /// new term or an unfreeze, as Go's `frozen`.
    pub(super) frozen: bool,
}

#[derive(Debug)]
pub(super) struct Leading {
    pub(super) tracker: Rc<QuorumAckTracker>,
    pub(super) proposals: Rc<Proposals>,
    /// The task that waits for the entries proposed to be durable.
    pub(super) durability: JoinHandle<()>,
    /// The task that applies the committed entries.
    pub(super) applier: JoinHandle<()>,
    pub(super) sessions: Rc<Sessions>,
    /// The task that expires the sessions.
    pub(super) expiry: JoinHandle<()>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    /// Opens the leader of `shard` of `namespace`, as Go's
    /// `NewLeaderController`: its database, with the key sorting
    /// `key_sorting`, or its own when that is `None`, then its log, whose
    /// recovery discards only the entries past the commit offset of the
    /// database. It serves no term until it is given one, and calls its
    /// followers through `rpc`.
    ///
    /// # Errors
    ///
    /// - Those of [`Db::open`], of [`Db::read_term`], and of the reads of the
    ///   database's commit offset.
    /// - Those of the log.
    pub async fn open(
        kv_factory: &Rc<kvstore::Factory<F>>,
        (wal_options, wal_buffer): (&WalOptions, &Buffer),
        runtime: Runtime,
        rpc: Rc<R>,
        namespace: &str,
        shard: i64,
        key_sorting: Option<Encoder>,
    ) -> Result<Rc<Self>, LeaderError> {
        let db = Rc::new(Db::open(kv_factory, namespace, shard, key_sorting).await?);
        let commit_offset = db.read_commit_offset().await?;
        let applied_offset = Rc::new(Cell::new(commit_offset));
        // Read before the log opens, unlike Go: a failure then leaves no log
        // with its trimming running
        let (term, term_options) = db.read_term().await?;
        let flush = DbFlush(Rc::downgrade(&db));
        let (applied, quorum) = (commit_watch(commit_offset), commit_watch(commit_offset));
        let wal_failure = WalFailure::default();
        let hooks = ShardHooks::new(namespace, shard, flush, wal_failure.clone());
        let start = LogStart::after(commit_offset);
        let wal = wal::open(wal_options, wal_buffer, hooks, start, &applied, &quorum).await?;
        db.enable_notifications(term_options.notifications_enabled);
        let role = if term == INVALID_TERM {
            Role::NotMember
        } else {
            Role::Fenced
        };
        tracing::info!(namespace, shard, term, "Created leader controller");
        Ok(Rc::new_cyclic(|this| LeaderController {
            this: Weak::clone(this),
            namespace: namespace.to_owned(),
            shard,
            runtime,
            rpc,
            kv_factory: Rc::clone(kv_factory),
            db: RefCell::new(Some(db)),
            wal,
            applied,
            quorum,
            wal_failure,
            max_entry_size: wal::max_entry_size(wal_options),
            encoded: RefCell::default(),
            applied_offset,
            role: RwLock::new(()),
            proposing: Mutex::new(()),
            reads: Reads::default(),
            state: RefCell::new(State {
                role,
                term,
                term_options,
                replication_factor: 0,
                leader_election_head_entry_id: invalid_entry_id(),
                followers: BTreeMap::new(),
                observers: BTreeMap::new(),
                leading: None,
                frozen: false,
            }),
            metrics: Rc::new(Metrics::new(namespace, shard)),
        }))
    }

    /// The role of the shard in its term.
    pub fn role(&self) -> Role {
        self.state.borrow().role
    }

    /// The term of the shard, or [`INVALID_TERM`] before the first one.
    pub fn term(&self) -> i64 {
        self.state.borrow().term
    }

    /// Whether the database enabled `feature`.
    pub fn is_feature_enabled(&self, feature: Feature) -> bool {
        self.db
            .borrow()
            .as_ref()
            .is_some_and(|db| db.features().contains(feature))
    }

    /// The offset of the last entry applied to the database, as Go's
    /// `CommitOffset`.
    pub fn commit_offset(&self) -> i64 {
        self.applied_offset.get()
    }

    /// Why the log stopped, if it did: the shard refuses the writes, and takes
    /// a new controller to open its log again.
    pub fn wal_failure(&self) -> Option<Arc<io::Error>> {
        self.wal_failure.cause()
    }

    /// Takes a checkpoint of the database, for a backup, as Go's
    /// `Checkpoint`. It waits for a change of term or of role to end first.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::Closed`]: the shard is closed.
    /// - Those of [`Db::snapshot`].
    pub async fn checkpoint(&self) -> Result<Checkpoint<F>, LeaderError> {
        let _role = self.role.read().await;
        let db = self.db.borrow().clone().ok_or(LeaderError::Closed)?;
        let snapshot = db.snapshot().await?;
        Ok(Checkpoint {
            snapshot,
            generation: self
                .kv_factory
                .database_generation(&self.namespace, self.shard),
        })
    }

    /// Runs `f` with the directory of the database, as Go's `WithDatabase`:
    /// no change of term or of role runs meanwhile, so the database stays
    /// the one of the checkpoint of `generation`.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::Closed`]: the shard is closed.
    /// - [`LeaderError::DatabaseReplaced`]: the database is not the one of
    ///   `generation` any more.
    pub async fn with_database<T>(
        &self,
        generation: u64,
        f: impl AsyncFnOnce(&Path) -> T,
    ) -> Result<T, LeaderError> {
        let _role = self.role.read().await;
        if self.db.borrow().is_none() {
            return Err(LeaderError::Closed);
        }
        let factory = &self.kv_factory;
        if factory.database_generation(&self.namespace, self.shard) != generation {
            return Err(LeaderError::DatabaseReplaced);
        }
        Ok(f(&factory.database_dir(&self.namespace, self.shard)).await)
    }

    /// The database, until the shard closes.
    pub(super) fn db(&self) -> Result<Rc<Db<F>>, LeaderError> {
        self.db.borrow().clone().ok_or(LeaderError::NotLeader)
    }

    pub(super) fn ack_offset_gauge(&self, name: &'static str, follower: String) -> SyncGauge {
        let labels = [
            KeyValue::new("shard", self.shard),
            KeyValue::new("follower", follower),
        ];
        new_sync_gauge(name, "", Unit::NONE, &labels)
    }

    pub(super) fn now_millis(&self) -> u64 {
        let now = self.runtime.system_time().duration_since(UNIX_EPOCH);
        now.map_or(0, |now| now.as_millis() as u64)
    }
}

#[cfg(test)]
#[path = "../../../test/controller/lead/leader_controller/leader_controller.rs"]
mod tests;
