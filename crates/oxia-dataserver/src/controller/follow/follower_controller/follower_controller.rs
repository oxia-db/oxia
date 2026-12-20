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

use std::cell::{Cell, OnceCell, RefCell};
use std::fmt;
use std::path::Path;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::time::UNIX_EPOCH;

use oxia_common::crc::Checksum;
use oxia_common::metric::{
    LatencyHistogram, SyncGauge, Unit, labels_for_shard, new_latency_histogram, new_sync_gauge,
};
use oxia_proto::io::oxia::proto::v1::HashRange;
use oxia_proto::replication::{
    DeleteShardRequestView, DeleteShardResponse, Feature, GetStatusRequestView, GetStatusResponse,
    NewTermOptionsView, ServingStatus,
};
use oxia_runtime::{JoinHandle, Runtime};
use roble::Fs;
use tokio::sync::{Notify, RwLock, watch};

use super::apply::state_applier;
use super::database::{DbProvider, close_db, init_database};
use super::error::{FollowerError, unavailable};
use crate::controller::follow::log_synchronizer::LogSynchronizer;
use crate::db::{Checkpoint, Db, DbError, INVALID_TERM, kvstore};
use crate::wal::{self, INVALID_OFFSET, Wal};

/// The failpoint, compio-sim's `buggify!`, that holds the response of an
/// installed snapshot, for the [`Duration`] that a test forces, before the
/// follower sends it: a test closes the leader's stream in between.
///
/// [`Duration`]: std::time::Duration
pub const HOLD_SNAPSHOT_RESPONSE: &str = "followerController.holdSnapshotResponse";

/// The failpoint, compio-sim's `buggify!`, that holds the applier of the
/// committed entries, for the [`Duration`] that a test forces, between the read
/// of an entry and its apply: a test installs a snapshot in between.
///
/// [`Duration`]: std::time::Duration
pub const HOLD_APPLY_AFTER_READ: &str = "followerController.holdApplyAfterRead";

/// The follower of a shard, as Go's `followerController`: it appends to its
/// log what the leader of its term replicates to it, acknowledges what it
/// synced, and applies to its database the entries up to the commit offset
/// that the leader advertises. It takes the terms that the coordinator gives
/// it, truncates its log to the head the leader of the term chose, and
/// installs the snapshots that a leader sends it in place of the entries it
/// trimmed.
///
/// Its gate, as Go's lock, is the read-write lock that the changes of term,
/// of log and of database close, and the task that applies the entries passes,
/// one entry at a time.
pub struct FollowerController<F: Fs> {
    pub(super) namespace: String,
    pub(super) shard: i64,
    pub(super) runtime: Runtime,
    pub(super) kv_factory: Rc<kvstore::Factory<F>>,
    pub(super) rw_mutex: RwLock<()>,
    pub(super) closed: Cell<bool>,
    pub(super) cancel: watch::Sender<bool>,
    pub(super) status: Rc<Cell<ServingStatus>>,
    pub(super) term: Cell<i64>,
    /// The commit offset already applied in the database.
    pub(super) commit_offset: Rc<Cell<i64>>,
    /// The highest commit offset advertised by the leader.
    pub(super) advertised_commit_offset: Rc<Cell<i64>>,
    /// The offset of the last entry appended, and not synced yet maybe.
    pub(super) last_appended_offset: Rc<Cell<i64>>,
    pub(super) wal: Rc<Wal<F>>,
    /// None while a snapshot replaces it, or once closed.
    pub(super) db: RefCell<Option<Rc<Db<F>>>>,
    pub(super) log_synchronizer: RefCell<Option<Rc<LogSynchronizer<F>>>>,
    /// Incremented when a snapshot replaces the log and the database: the
    /// state applier discards the entries it read before.
    pub(super) snapshot_generation: Cell<u64>,
    pub(super) state_applier_cond: Rc<Notify>,
    /// Awaited once, by the shut down.
    state_applier: RefCell<JoinHandle<()>>,
    /// The hash range of the split child that the follower is a member of,
    /// while it observes the parent: it filters the parent's snapshot, and the
    /// parent's entries as it applies them. Set by the streams of the parent,
    /// and cleared by a new term, as Go's `splitHashRange`.
    pub(super) split_hash_range: RefCell<Option<HashRange>>,
    /// The range of the parent, set with the other when the coordinator sent
    /// it.
    pub(super) split_parent_hash_range: RefCell<Option<HashRange>>,
    pub(super) metrics: Metrics,
}

impl<F: Fs> fmt::Debug for FollowerController<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FollowerController")
            .field("namespace", &self.namespace)
            .field("shard", &self.shard)
            .field("status", &self.status.get())
            .field("term", &self.term.get())
            .field("commit_offset", &self.commit_offset.get())
            .field("closed", &self.closed.get())
            .finish()
    }
}

/// What a follower records of its appends and of its checksums, as Go's
/// `followerController`: a replica that diverges shows in the checksums.
pub(super) struct Metrics {
    pub(super) write_latency: Rc<LatencyHistogram>,
    pub(super) checksum: SyncGauge,
    pub(super) wal_checksum: SyncGauge,
}

impl Metrics {
    fn new(namespace: &str, shard: i64) -> Self {
        let labels = labels_for_shard(namespace, shard);
        Metrics {
            write_latency: Rc::new(new_latency_histogram(
                "oxia_server_follower_write_latency",
                "Latency for write operations in the follower",
                &labels,
            )),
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
}

impl<F: Fs + 'static> FollowerController<F> {
    /// Opens the follower of `shard` of `namespace`, as Go's
    /// `NewFollowerController`: its database, with the key sorting of
    /// `new_term_options`, or its own without one, then its log, and starts
    /// the task that applies the committed entries. It is fenced if its
    /// database recorded a term, and else no member of the shard.
    ///
    /// # Errors
    ///
    /// - Those of [`Db::open`], of [`Db::read_term`], and of the reads of the
    ///   database's commit offset.
    /// - Those of [`wal::Factory::new_wal`].
    pub async fn new(
        kv_factory: Rc<kvstore::Factory<F>>,
        wal_factory: &wal::Factory<F>,
        runtime: Runtime,
        namespace: &str,
        shard: i64,
        new_term_options: Option<&NewTermOptionsView<'_>>,
    ) -> Result<Rc<Self>, FollowerError> {
        let (raw_term, raw_commit_offset, db) =
            init_database(&kv_factory, namespace, shard, new_term_options).await?;
        let commit_offset = Rc::new(Cell::new(raw_commit_offset));
        let controller = Rc::new(OnceCell::new());
        let provider = DbProvider {
            commit_offset: Rc::clone(&commit_offset),
            controller: Rc::clone(&controller),
        };
        let wal = match wal_factory.new_wal(namespace, shard, provider).await {
            Ok(wal) => wal,
            Err(err) => {
                let _ = db.close().await;
                return Err(err.into());
            }
        };
        let mut last_appended_offset = wal.last_offset();
        if last_appended_offset == INVALID_OFFSET {
            last_appended_offset = raw_commit_offset;
        }
        let status = if raw_term != INVALID_TERM {
            ServingStatus::FENCED
        } else {
            ServingStatus::NOT_MEMBER
        };
        let fc = Rc::new_cyclic(|fc| FollowerController {
            namespace: namespace.to_owned(),
            shard,
            runtime: runtime.clone(),
            kv_factory,
            rw_mutex: RwLock::new(()),
            closed: Cell::new(false),
            cancel: watch::Sender::new(false),
            status: Rc::new(Cell::new(status)),
            term: Cell::new(raw_term),
            commit_offset,
            advertised_commit_offset: Rc::new(Cell::new(raw_commit_offset)),
            last_appended_offset: Rc::new(Cell::new(last_appended_offset)),
            wal,
            db: RefCell::new(Some(Rc::new(db))),
            log_synchronizer: RefCell::new(None),
            snapshot_generation: Cell::new(0),
            state_applier_cond: Rc::new(Notify::new()),
            state_applier: RefCell::new(runtime.spawn(state_applier(Weak::clone(fc)))),
            split_hash_range: RefCell::new(None),
            split_parent_hash_range: RefCell::new(None),
            metrics: Metrics::new(namespace, shard),
        });
        let _ = controller.set(Rc::downgrade(&fc));
        tracing::info!(
            namespace,
            shard,
            term = raw_term,
            head_offset = last_appended_offset,
            commit_offset = raw_commit_offset,
            "Created follower"
        );
        Ok(fc)
    }

    /// Closes the follower, as Go's `Close`: it stops applying entries, ends
    /// the replication stream, and closes the log and the database. Closing it
    /// again does nothing.
    ///
    /// # Errors
    ///
    /// Those of [`Wal::close`] and of [`Db::close`]. Both are closed even when
    /// the other fails.
    pub async fn close(&self) -> Result<(), FollowerError> {
        if self.closed.replace(true) {
            return Ok(());
        }
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term = self.term.get(),
            "Closing follower controller"
        );
        let result = self.shut_down(false).await;
        match &result {
            Ok(()) => tracing::info!(
                namespace = self.namespace,
                shard = self.shard,
                "Follower controller closed"
            ),
            Err(error) => tracing::error!(
                namespace = self.namespace,
                shard = self.shard,
                %error,
                "Follower controller closed with error"
            ),
        }
        result
    }

    async fn shut_down(&self, delete: bool) -> Result<(), FollowerError> {
        self.cancel.send_replace(true);
        std::future::poll_fn(|cx| Pin::new(&mut *self.state_applier.borrow_mut()).poll(cx)).await;
        let _lock = self.rw_mutex.write().await;
        let synchronizer = self.log_synchronizer.borrow_mut().take();
        if let Some(synchronizer) = synchronizer {
            synchronizer.close().await;
        }
        let db = self.db.borrow_mut().take();
        let (wal, db) = if delete {
            let wal = self.wal.delete().await;
            let db = match db.and_then(Rc::into_inner) {
                Some(db) => db.delete().await,
                None => Ok(()),
            };
            (wal, db)
        } else {
            (self.wal.close().await, close_db(db).await)
        };
        wal?;
        db?;
        Ok(())
    }

    /// The status of the shard.
    pub fn status(&self) -> ServingStatus {
        self.status.get()
    }

    /// The term of the shard, or [`INVALID_TERM`] before the first one.
    pub fn term(&self) -> i64 {
        self.term.get()
    }

    /// The offset of the last entry applied to the database.
    pub fn commit_offset(&self) -> i64 {
        self.commit_offset.get()
    }

    /// Takes a checkpoint of the database, for a backup, as Go's
    /// `Checkpoint`. It waits for a change of term, of log or of database to
    /// end first.
    ///
    /// # Errors
    ///
    /// - [`FollowerError::ResourceUnavailable`]: the follower is closed, or
    ///   installs a snapshot.
    /// - Those of [`Db::snapshot`].
    pub async fn checkpoint(&self) -> Result<Checkpoint<F>, FollowerError> {
        let _lock = self.rw_mutex.read().await;
        if self.closed.get() {
            return Err(FollowerError::ResourceUnavailable);
        }
        let db = self
            .db
            .borrow()
            .clone()
            .ok_or(FollowerError::ResourceUnavailable)?;
        let snapshot = db.snapshot().await?;
        Ok(Checkpoint {
            snapshot,
            generation: self
                .kv_factory
                .database_generation(&self.namespace, self.shard),
        })
    }

    /// Runs `f` with the directory of the database, as Go's `WithDatabase`:
    /// no change of term, of log or of database runs meanwhile, so the
    /// database stays the one of the checkpoint of `generation`.
    ///
    /// # Errors
    ///
    /// - [`FollowerError::ResourceUnavailable`]: the follower is closed, or
    ///   installs a snapshot.
    /// - [`FollowerError::DatabaseReplaced`]: the database is not the one of
    ///   `generation` any more.
    pub async fn with_database<T>(
        &self,
        generation: u64,
        f: impl AsyncFnOnce(&Path) -> T,
    ) -> Result<T, FollowerError> {
        let _lock = self.rw_mutex.read().await;
        if self.closed.get() || self.db.borrow().is_none() {
            return Err(FollowerError::ResourceUnavailable);
        }
        let factory = &self.kv_factory;
        if factory.database_generation(&self.namespace, self.shard) != generation {
            return Err(FollowerError::DatabaseReplaced);
        }
        Ok(f(&factory.database_dir(&self.namespace, self.shard)).await)
    }

    /// The status of the follower, as Go's `GetStatus`.
    ///
    /// # Errors
    ///
    /// [`FollowerError::Closed`]: the follower is closed.
    pub fn get_status(
        &self,
        _request: &GetStatusRequestView<'_>,
    ) -> Result<GetStatusResponse, FollowerError> {
        if self.closed.get() {
            return Err(FollowerError::Closed);
        }
        Ok(GetStatusResponse {
            term: self.term.get(),
            status: self.status.get().into(),
            head_offset: self.last_appended_offset.get(),
            commit_offset: self.commit_offset.get(),
            ..GetStatusResponse::default()
        })
    }

    /// Closes the follower, and removes its log and its database, as Go's
    /// `Delete`.
    ///
    /// # Errors
    ///
    /// - [`FollowerError::Closed`]: the follower is closed.
    /// - [`FollowerError::InvalidTerm`]: the term is before the follower's.
    /// - [`FollowerError::Unavailable`]: the log or the database failed.
    pub async fn delete(
        &self,
        request: &DeleteShardRequestView<'_>,
    ) -> Result<DeleteShardResponse, FollowerError> {
        if self.closed.get() {
            return Err(FollowerError::Closed);
        }
        if request.term < self.term.get() {
            return Err(FollowerError::InvalidTerm {
                term: request.term,
                current: self.term.get(),
            });
        }
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term = self.term.get(),
            "Deleting shard"
        );
        self.closed.set(true);
        match self.shut_down(true).await {
            Ok(()) => {
                tracing::info!(
                    namespace = self.namespace,
                    shard = self.shard,
                    "Follower controller deleted"
                );
                Ok(DeleteShardResponse::default())
            }
            Err(error) => {
                tracing::error!(
                    namespace = self.namespace,
                    shard = self.shard,
                    %error,
                    "Follower controller deleted with error"
                );
                Err(unavailable("delete follower failed", error))
            }
        }
    }

    /// Whether the database enabled `feature`, as Go's `IsFeatureEnabled`.
    pub fn is_feature_enabled(&self, feature: Feature) -> bool {
        self.db
            .borrow()
            .as_ref()
            .is_some_and(|db| db.features().contains(feature))
    }

    /// The checksum of the database, as Go's `Checksum`.
    pub fn checksum(&self) -> Checksum {
        self.db
            .borrow()
            .as_ref()
            .map_or(Checksum(0), |db| db.checksum())
    }

    pub(super) fn log_synchronizer_is_valid(&self) -> bool {
        self.log_synchronizer
            .borrow()
            .as_ref()
            .is_some_and(|synchronizer| synchronizer.is_valid())
    }

    pub(super) fn db(&self) -> Result<Rc<Db<F>>, FollowerError> {
        self.db.borrow().clone().ok_or(DbError::Closed.into())
    }

    pub(super) fn now_millis(&self) -> u64 {
        let now = self.runtime.system_time().duration_since(UNIX_EPOCH);
        now.map_or(0, |now| now.as_millis() as u64)
    }
}
