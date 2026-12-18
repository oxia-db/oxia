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

//! The follower of a shard, as `follower_controller.go` is in Go.

use std::cell::{Cell, OnceCell, RefCell};
use std::fmt;
use std::path::Path;
use std::rc::{Rc, Weak};
use std::time::{Duration, UNIX_EPOCH};

use buffa::{DecodeError, EnumValue, Message, MessageView};
use bytes::Bytes;
use oxia_common::compare::Encoder;
use oxia_common::constant::ProtocolError;
use oxia_common::crc::Checksum;
use oxia_common::feature;
use oxia_common::metric::{
    LatencyHistogram, SyncGauge, Unit, labels_for_shard, new_latency_histogram, new_sync_gauge,
};
use oxia_common::rpc::grpc::{Code, Status};
use oxia_proto::io::oxia::proto::v1::{HashRange, WriteResponse};
use oxia_proto::replication::{
    DeleteShardRequestView, DeleteShardResponse, EntryId, Feature, GetStatusRequestView,
    GetStatusResponse, KeySortingType, LogEntry, LogEntryView, NewTermOptionsView,
    NewTermRequestView, NewTermResponse, ServingStatus, SnapshotChunkView, SnapshotResponse,
    TruncateRequestView, TruncateResponse,
};
use oxia_runtime::{JoinHandle, Runtime};
use roble::Fs;
use tokio::sync::{Notify, RwLock, watch};

use super::log_synchronizer::{LogSynchronizer, LogSynchronizerParams, unless_canceled};
use crate::controller::lead::WrapperUpdateCallback;
use crate::controller::lead::leader_controller::get_log_state;
use crate::controller::statemachine::{
    StateMachineError, apply_log_entry, apply_log_entry_with_split_filter,
};
use crate::db::{
    Checkpoint, Db, DbError, DeferredSplitFilter, INVALID_TERM, SplitFilter, TermOptions,
    filter_db_for_split, kvstore,
};
use crate::router::stream::{ShardEnd, ToShard};
use crate::wal::{self, CommitOffsetProvider, INVALID_OFFSET, Wal, WalError};

/// How long the state applier first waits to retry an entry that fails, as
/// Go's `DefaultInitialInterval`; it waits half as long again after each
/// failure, up to [`MAX_RETRY_INTERVAL`], with a jitter of half of it.
const INITIAL_RETRY_INTERVAL: Duration = Duration::from_millis(100);
const MAX_RETRY_INTERVAL: Duration = Duration::from_secs(60);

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
    namespace: String,
    shard: i64,
    runtime: Runtime,
    kv_factory: Rc<kvstore::Factory<F>>,
    rw_mutex: RwLock<()>,
    closed: Cell<bool>,
    cancel: watch::Sender<bool>,
    status: Rc<Cell<ServingStatus>>,
    term: Cell<i64>,
    /// The commit offset already applied in the database.
    commit_offset: Rc<Cell<i64>>,
    /// The highest commit offset advertised by the leader.
    advertised_commit_offset: Rc<Cell<i64>>,
    /// The offset of the last entry appended, and not synced yet maybe.
    last_appended_offset: Rc<Cell<i64>>,
    wal: Rc<Wal<F>>,
    /// None while a snapshot replaces it, or once closed.
    db: RefCell<Option<Rc<Db<F>>>>,
    log_synchronizer: RefCell<Option<Rc<LogSynchronizer<F>>>>,
    /// Incremented when a snapshot replaces the log and the database: the
    /// state applier discards the entries it read before.
    snapshot_generation: Cell<u64>,
    state_applier_cond: Rc<Notify>,
    state_applier: RefCell<Option<JoinHandle<()>>>,
    /// The hash range of the split child that the follower is a member of,
    /// while it observes the parent: it filters the parent's snapshot, and the
    /// parent's entries as it applies them. Set by the streams of the parent,
    /// and cleared by a new term, as Go's `splitHashRange`.
    split_hash_range: RefCell<Option<HashRange>>,
    /// The range of the parent, set with the other when the coordinator sent
    /// it.
    split_parent_hash_range: RefCell<Option<HashRange>>,
    metrics: Metrics,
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
struct Metrics {
    write_latency: Rc<LatencyHistogram>,
    checksum: SyncGauge,
    wal_checksum: SyncGauge,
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
                "oxia_dataserver_db_checksum",
                "The current DB checksum value",
                Unit("count"),
                &labels,
            ),
            wal_checksum: new_sync_gauge(
                "oxia_dataserver_wal_checksum",
                "The current WAL checksum value",
                Unit("count"),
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
        let db = Rc::new(db);
        let commit_offset = Rc::new(Cell::new(raw_commit_offset));
        let controller = Rc::new(OnceCell::new());
        let provider = DbProvider {
            commit_offset: Rc::clone(&commit_offset),
            controller: Rc::clone(&controller),
        };
        let wal = match wal_factory.new_wal(namespace, shard, provider).await {
            Ok(wal) => wal,
            Err(err) => {
                if let Some(db) = Rc::into_inner(db) {
                    let _ = db.close().await;
                }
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
        let fc = Rc::new(FollowerController {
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
            db: RefCell::new(Some(db)),
            log_synchronizer: RefCell::new(None),
            snapshot_generation: Cell::new(0),
            state_applier_cond: Rc::new(Notify::new()),
            state_applier: RefCell::new(None),
            split_hash_range: RefCell::new(None),
            split_parent_hash_range: RefCell::new(None),
            metrics: Metrics::new(namespace, shard),
        });
        let _ = controller.set(Rc::downgrade(&fc));
        let applier = runtime.spawn(state_applier(Rc::downgrade(&fc)));
        *fc.state_applier.borrow_mut() = Some(applier);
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
        let applier = self.state_applier.borrow_mut().take();
        if let Some(applier) = applier {
            applier.await;
        }
        let _lock = self.rw_mutex.write().await;
        let synchronizer = self.log_synchronizer.borrow_mut().take();
        if let Some(synchronizer) = synchronizer {
            synchronizer.close().await;
        }
        let db = self.db.borrow_mut().take().and_then(Rc::into_inner);
        let (wal, db) = if delete {
            let wal = self.wal.delete().await;
            let db = match db {
                Some(db) => db.delete().await,
                None => Ok(()),
            };
            (wal, db)
        } else {
            let wal = self.wal.close().await;
            let db = match db {
                Some(db) => db.close().await,
                None => Ok(()),
            };
            (wal, db)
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

    /// Serves the replication stream `stream` of the leader of `term`, or of a
    /// leader that doesn't send its term when it is -1, as Go's
    /// `AppendEntries`: it appends the entries that the leader sends, and acks
    /// them once synced, until the stream ends, and ends it with its status.
    /// A stream of the leader of the term replaces the one it opened before.
    ///
    /// # Errors
    ///
    /// - [`FollowerError::Closed`]: the follower is closed.
    /// - [`FollowerError::NotMember`]: the follower has no term yet.
    /// - [`FollowerError::InvalidTerm`]: the term isn't the follower's, or an
    ///   entry's is not.
    /// - [`FollowerError::Replicating`]: a leader without a term opens a
    ///   stream while another is open.
    /// - [`FollowerError::InvalidNextOffset`]: an entry doesn't follow the
    ///   last one.
    /// - [`FollowerError::Canceled`]: the stream was replaced, or the follower
    ///   fenced or closed, or the leader is gone.
    /// - Those of the log.
    pub async fn append_entries(&self, stream: ShardEnd, term: i64) -> Result<(), FollowerError> {
        let synchronizer = match self.new_log_synchronizer(stream, term).await {
            Ok(synchronizer) => synchronizer,
            Err(rejected) => {
                let (error, stream) = *rejected;
                stream.close(error.status());
                return Err(error);
            }
        };
        let (result, stream) = synchronizer.sync_and_close().await;
        stream.close(match &result {
            Ok(()) => Status::new(Code::Ok, ""),
            Err(error) => error.status(),
        });
        result
    }

    async fn new_log_synchronizer(
        &self,
        stream: ShardEnd,
        term: i64,
    ) -> Result<Rc<LogSynchronizer<F>>, Box<(FollowerError, ShardEnd)>> {
        if self.closed.get() {
            return Err(Box::new((FollowerError::Closed, stream)));
        }
        let _lock = self.rw_mutex.write().await;
        if self.closed.get() {
            return Err(Box::new((FollowerError::Closed, stream)));
        }
        if self.status.get() == ServingStatus::NOT_MEMBER {
            return Err(Box::new((FollowerError::NotMember, stream)));
        }
        if term != INVALID_TERM && term != self.term.get() {
            let current = self.term.get();
            return Err(Box::new((
                FollowerError::InvalidTerm { term, current },
                stream,
            )));
        }
        let old = self.log_synchronizer.borrow().clone();
        if let Some(old) = old.filter(|old| old.is_valid()) {
            if term == INVALID_TERM {
                return Err(Box::new((FollowerError::Replicating, stream)));
            }
            tracing::warn!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                "Replacing the replication stream of the leader"
            );
            old.close().await;
        }
        let status = Rc::clone(&self.status);
        let synchronizer = LogSynchronizer::new(LogSynchronizerParams {
            namespace: self.namespace.clone(),
            shard: self.shard,
            term: self.term.get(),
            runtime: self.runtime.clone(),
            wal: Rc::clone(&self.wal),
            advertised_commit_offset: Rc::clone(&self.advertised_commit_offset),
            last_appended_offset: Rc::clone(&self.last_appended_offset),
            state_applier_cond: Rc::clone(&self.state_applier_cond),
            stream,
            on_append: Box::new(move || status.set(ServingStatus::FOLLOWER)),
            write_latency: Rc::clone(&self.metrics.write_latency),
        });
        *self.log_synchronizer.borrow_mut() = Some(Rc::clone(&synchronizer));
        Ok(synchronizer)
    }

    /// Fences the follower in the term of `request`, as Go's `NewTerm`: it
    /// ends the replication stream, records the term, with its options, and
    /// returns the head of its log and its commit offset, for the election.
    /// The commit offset is the highest that the leader advertised, which the
    /// follower applies, or that of its database.
    ///
    /// # Errors
    ///
    /// - [`FollowerError::Closed`]: the follower is closed.
    /// - [`FollowerError::InvalidTerm`]: the term is before the follower's.
    /// - [`FollowerError::UnsupportedFeatures`]: the term pins features that
    ///   this binary doesn't support.
    /// - [`FollowerError::Unavailable`]: the conversion of the database to the
    ///   key sorting of the term failed, which leaves it as it was, or without
    ///   a database if it can't be opened again, or the database or the log
    ///   failed.
    pub async fn new_term(
        &self,
        req: &NewTermRequestView<'_>,
    ) -> Result<NewTermResponse, FollowerError> {
        if self.closed.get() {
            return Err(FollowerError::Closed);
        }
        let new_term = req.term;
        let new_term_options = req.options.as_option();
        if new_term < self.term.get() {
            tracing::warn!(
                namespace = self.namespace,
                shard = self.shard,
                current_term = self.term.get(),
                new_term,
                "Failed to fence with invalid term"
            );
            return Err(FollowerError::InvalidTerm {
                term: new_term,
                current: self.term.get(),
            });
        }
        let _lock = self.rw_mutex.write().await;
        if self.closed.get() {
            return Err(FollowerError::Closed);
        }
        if new_term < self.term.get() {
            return Err(FollowerError::InvalidTerm {
                term: new_term,
                current: self.term.get(),
            });
        }

        let unsupported = feature::unsupported(
            new_term_options
                .into_iter()
                .flat_map(|options| options.features.iter().copied()),
        );
        if !unsupported.is_empty() {
            tracing::error!(
                namespace = self.namespace,
                shard = self.shard,
                new_term,
                ?unsupported,
                "Rejecting new term: it pins features not supported by this binary"
            );
            return Err(FollowerError::UnsupportedFeatures {
                term: new_term,
                features: unsupported,
            });
        }

        let synchronizer = self.log_synchronizer.borrow_mut().take();
        if let Some(synchronizer) = synchronizer {
            synchronizer.close().await;
        }

        // The split range only holds in the parent's term: a follower of the
        // child applies the child's entries, and installs its snapshots, as
        // they are. The split filter of the database tells how it applies the
        // parent's entries that it replays
        self.split_hash_range.replace(None);
        self.split_parent_hash_range.replace(None);

        // The database takes the key sorting of the term, as a leader opens its
        // database with it: a database created without a term, e.g. for a
        // stream of the leader that reached the node first, sorts
        // hierarchically
        let key_sorting = new_term_options.and_then(|options| encoder_of(options.key_sorting));
        let encoder = self.db()?.encoder();
        if key_sorting.is_some_and(|wanted| wanted != encoder) {
            self.convert_database(new_term_options)
                .await
                .map_err(|e| unavailable("database conversion failed", e))?;
        }

        let db = self.db()?;
        let db_option = TermOptions::of_new_term(new_term_options);
        db.enable_notifications(db_option.notifications_enabled);
        db.update_term(new_term, &db_option, self.now_millis())
            .await
            .map_err(|e| unavailable("persistent term failed", e))?;
        self.term.set(new_term);
        self.status.set(ServingStatus::FENCED);

        self.wal
            .sync()
            .await
            .map_err(|e| unavailable("wal sync failed", e))?;
        self.state_applier_cond.notify_one();
        let (head_entry_id, db_commit_offset) =
            match get_log_state::<F, FollowerError>(&self.wal, &db).await {
                Ok(state) => state,
                Err(error) => {
                    tracing::warn!(
                        namespace = self.namespace,
                        shard = self.shard,
                        %error,
                        new_term,
                        "Failed to get the head entry"
                    );
                    return Err(unavailable("get head entry failed", error));
                }
            };
        let commit_offset = self.advertised_commit_offset.get().max(db_commit_offset);
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term = new_term,
            head_term = head_entry_id.term,
            head_offset = head_entry_id.offset,
            commit_offset,
            "Follower successfully initialized in new term"
        );
        Ok(NewTermResponse {
            head_entry_id: head_entry_id.into(),
            features_enabled: db.features().iter().map(EnumValue::from).collect(),
            commit_offset: Some(commit_offset),
            ..NewTermResponse::default()
        })
    }

    /// Opens the database again with the key sorting of a new term, which
    /// converts it. If it can't, it opens the database as it is, for the next
    /// new term to convert. Must be called while holding the lock.
    async fn convert_database(
        &self,
        new_term_options: Option<&NewTermOptionsView<'_>>,
    ) -> Result<(), FollowerError> {
        // The follower keeps its commit offset: flush the entries it applied,
        // which a close that fails could lose
        self.db()?.flush().await?;
        // The store is closed even when its close reports an error, so a
        // failed close is recovered by opening it again as well
        let old_db = self.db.borrow_mut().take().and_then(Rc::into_inner);
        let closed = match old_db {
            Some(old_db) => old_db.close().await.map_err(FollowerError::from),
            None => Ok(()),
        };
        let converted = match closed {
            Ok(()) => init_database(
                &self.kv_factory,
                &self.namespace,
                self.shard,
                new_term_options,
            )
            .await
            .map(|(_, _, db)| *self.db.borrow_mut() = Some(Rc::new(db))),
            Err(error) => Err(error),
        };
        let Err(error) = converted else {
            return Ok(());
        };
        tracing::warn!(
            namespace = self.namespace,
            shard = self.shard,
            %error,
            "Recovering database after failed conversion"
        );
        match init_database(&self.kv_factory, &self.namespace, self.shard, None).await {
            Ok((_, _, db)) => {
                *self.db.borrow_mut() = Some(Rc::new(db));
                Err(error)
            }
            Err(init_error) => {
                tracing::error!(
                    namespace = self.namespace,
                    shard = self.shard,
                    error = %init_error,
                    "Failed to recover database, follower is in a broken state"
                );
                Err(FollowerError::FailedRecovery {
                    error: Box::new(error),
                    recovery: Box::new(init_error),
                })
            }
        }
    }

    /// Makes the follower a member of the split child of `hash_range`, as Go's
    /// `SetSplitHashRange`: it filters the snapshot of the parent that it
    /// installs, and the parent's entries that it applies, to the range, with
    /// `parent_hash_range`, the range of the parent, if known. The range comes
    /// with a stream of the parent in `term`, and holds only in that term: a
    /// stream of another term, such as a late one of a parent fenced since,
    /// doesn't set it, and a new term clears it.
    pub async fn set_split_hash_range(
        &self,
        hash_range: HashRange,
        parent_hash_range: Option<HashRange>,
        term: i64,
    ) {
        let _lock = self.rw_mutex.write().await;
        let current = self.term.get();
        if term != INVALID_TERM && current != INVALID_TERM && term != current {
            return;
        }
        self.split_hash_range.replace(Some(hash_range));
        self.split_parent_hash_range.replace(parent_hash_range);
    }

    /// Truncates the log after the head entry of `req`, which the leader of
    /// the term chose, as Go's `Truncate`, and makes the fenced node a
    /// follower.
    ///
    /// # Errors
    ///
    /// - [`FollowerError::Closed`]: the follower is closed.
    /// - [`FollowerError::Replicating`]: a replication stream is open.
    /// - [`FollowerError::InvalidStatus`]: the follower isn't fenced.
    /// - [`FollowerError::InvalidTerm`]: the term isn't the follower's.
    /// - [`FollowerError::TruncateBelowCommitOffset`]: the head is before the
    ///   entries applied to the database.
    /// - [`FollowerError::Unavailable`]: the log failed.
    pub async fn truncate(
        &self,
        req: &TruncateRequestView<'_>,
    ) -> Result<TruncateResponse, FollowerError> {
        if self.closed.get() {
            return Err(FollowerError::Closed);
        }
        let _lock = self.rw_mutex.write().await;
        if self.closed.get() {
            return Err(FollowerError::Closed);
        }
        if self.log_synchronizer_is_valid() {
            return Err(FollowerError::Replicating);
        }
        if self.status.get() != ServingStatus::FENCED {
            return Err(FollowerError::InvalidStatus {
                status: self.status.get(),
            });
        }
        if req.term != self.term.get() {
            return Err(FollowerError::InvalidTerm {
                term: req.term,
                current: self.term.get(),
            });
        }
        let head_offset = req.head_entry_id.offset;
        let commit_offset = self.commit_offset.get();
        if head_offset < commit_offset {
            return Err(FollowerError::TruncateBelowCommitOffset {
                offset: head_offset,
                commit_offset,
            });
        }
        self.status.set(ServingStatus::FOLLOWER);
        let head_offset = self.wal.truncate(head_offset).await.map_err(|e| {
            let context = format!(
                "failed to truncate wal. truncate-offset: {head_offset} - wal-last-offset: {}",
                self.wal.last_offset()
            );
            unavailable(context, e)
        })?;
        self.last_appended_offset.set(head_offset);
        Ok(TruncateResponse {
            head_entry_id: EntryId {
                term: req.term,
                offset: head_offset,
                ..EntryId::default()
            }
            .into(),
            ..TruncateResponse::default()
        })
    }

    /// Installs the snapshot that a leader sends on `stream`, as Go's
    /// `InstallSnapshot`: it replaces the log and the database, answers the
    /// commit offset of the snapshot, and makes the node a follower. The
    /// stream ends with its status.
    ///
    /// The log and the database are replaced from the first chunk on, even if
    /// the install fails: the database is then opened again from what is on
    /// disk.
    ///
    /// # Errors
    ///
    /// - [`FollowerError::Closed`]: the follower is closed.
    /// - [`FollowerError::Replicating`]: a replication stream is open.
    /// - [`FollowerError::InvalidTerm`]: the snapshot's term isn't the
    ///   follower's.
    /// - [`FollowerError::Unavailable`]: the stream, the log, the database, or
    ///   the snapshot's files failed.
    pub async fn install_snapshot(&self, stream: ShardEnd) -> Result<(), FollowerError> {
        let result = self.install_snapshot0(&stream).await;
        stream.close(match &result {
            Ok(()) => Status::new(Code::Ok, ""),
            Err(error) => error.status(),
        });
        if let Err(error) = &result {
            tracing::error!(
                namespace = self.namespace,
                shard = self.shard,
                %error,
                "Follower controller installed snapshot with error"
            );
        }
        result
    }

    async fn install_snapshot0(&self, stream: &ShardEnd) -> Result<(), FollowerError> {
        if self.closed.get() {
            return Err(FollowerError::Closed);
        }
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term = self.term.get(),
            "Installing snapshot..."
        );
        let _lock = self.rw_mutex.write().await;
        if self.closed.get() {
            return Err(FollowerError::Closed);
        }
        if self.log_synchronizer_is_valid() {
            return Err(FollowerError::Replicating);
        }

        stream.grant(1);
        let term = self.term.get();
        let Some(first_chunk) = next_chunk(stream, "failed to read first snapshot chunk").await?
        else {
            return Ok(());
        };
        let first = decode_chunk(&first_chunk)?;
        if term != INVALID_TERM && first.term != INVALID_TERM && term != first.term {
            return Err(FollowerError::InvalidTerm {
                term: first.term,
                current: term,
            });
        }

        self.snapshot_generation
            .set(self.snapshot_generation.get() + 1);
        self.wal
            .clear()
            .await
            .map_err(|e| unavailable("failed to clear WAL", e))?;
        self.last_appended_offset.set(INVALID_OFFSET);
        self.commit_offset.set(INVALID_OFFSET);
        self.advertised_commit_offset.set(INVALID_OFFSET);

        let result = self.replace_database(stream, &first).await;
        if result.is_err() && self.db.borrow().is_none() {
            self.recover_database().await;
        }
        result
    }

    async fn replace_database(
        &self,
        stream: &ShardEnd,
        first: &SnapshotChunkView<'_>,
    ) -> Result<(), FollowerError> {
        let old_db = self.db.borrow_mut().take().and_then(Rc::into_inner);
        if let Some(old_db) = old_db {
            old_db
                .close()
                .await
                .map_err(|e| unavailable("failed to close Database", e))?;
        }
        let mut loader = self
            .kv_factory
            .new_snapshot_loader(&self.namespace, self.shard)
            .await
            .map_err(|e| unavailable("failed to create snapshot loader", e))?;
        let loaded = self.load_snapshot_chunks(&mut loader, first, stream).await;
        let total_size = match loaded {
            Ok(total_size) => total_size,
            Err(error) => {
                let _ = loader.close().await;
                return Err(error);
            }
        };
        if let Err(error) = loader.complete().await {
            let _ = loader.close().await;
            return Err(unavailable("failed to complete snapshot", error));
        }
        let _ = loader.close().await;

        let (raw_term, raw_commit_offset, db) =
            init_database(&self.kv_factory, &self.namespace, self.shard, None)
                .await
                .map_err(|e| unavailable("failed to initialize database", e))?;
        *self.db.borrow_mut() = Some(Rc::new(db));
        self.term.set(raw_term);
        self.commit_offset.set(raw_commit_offset);
        self.last_appended_offset.set(raw_commit_offset);
        self.advertised_commit_offset.set(raw_commit_offset);

        let split_hash_range = self.split_hash_range.borrow().clone();
        if let Some(hash_range) = split_hash_range {
            let db = self.db()?;
            let parent_hash_range = self.split_parent_hash_range.borrow().clone();
            filter_split_snapshot(
                &db,
                &hash_range,
                parent_hash_range.as_ref(),
                self.now_millis(),
            )
            .await
            .map_err(|e| unavailable("failed to filter snapshot for split", e))?;
        }

        let response = SnapshotResponse {
            ack_offset: raw_commit_offset,
            ..SnapshotResponse::default()
        };
        stream
            .send(Bytes::from(response.encode_to_vec()))
            .await
            .map_err(|_| {
                unavailable("failed to send snapshot response", FollowerError::Canceled)
            })?;
        self.status.set(ServingStatus::FOLLOWER);
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term = raw_term,
            snapshot_size = total_size,
            commit_offset = raw_commit_offset,
            "Successfully installed snapshot"
        );
        Ok(())
    }

    async fn recover_database(&self) {
        tracing::warn!(
            namespace = self.namespace,
            shard = self.shard,
            "Recovering database after failed snapshot install"
        );
        match init_database(&self.kv_factory, &self.namespace, self.shard, None).await {
            Ok((_, commit_offset, db)) => {
                *self.db.borrow_mut() = Some(Rc::new(db));
                self.last_appended_offset.set(commit_offset);
                self.commit_offset.set(commit_offset);
                self.advertised_commit_offset.set(commit_offset);
            }
            Err(error) => tracing::error!(
                namespace = self.namespace,
                shard = self.shard,
                %error,
                "Failed to recover database, follower is in a broken state"
            ),
        }
    }

    async fn load_snapshot_chunks(
        &self,
        loader: &mut kvstore::SnapshotLoader<F>,
        first: &SnapshotChunkView<'_>,
        stream: &ShardEnd,
    ) -> Result<i64, FollowerError> {
        self.add_chunk(loader, first).await?;
        let mut total_size = first.content.len() as i64;
        while let Some(chunk) = next_chunk(stream, "failed to read snapshot chunk").await? {
            let chunk = decode_chunk(&chunk)?;
            self.add_chunk(loader, &chunk).await?;
            total_size += chunk.content.len() as i64;
        }
        Ok(total_size)
    }

    async fn add_chunk(
        &self,
        loader: &mut kvstore::SnapshotLoader<F>,
        chunk: &SnapshotChunkView<'_>,
    ) -> Result<(), FollowerError> {
        let name = String::from_utf8_lossy(chunk.name);
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            chunk_name = %name,
            chunk_size = chunk.content.len(),
            chunk_progress = format!("{}/{}", chunk.chunk_index, chunk.chunk_count),
            "Applying snapshot chunk"
        );
        loader
            .add_chunk(&name, chunk.chunk_index, chunk.chunk_count, chunk.content)
            .await
            .map_err(|e| unavailable("failed to add snapshot chunk", e))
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

    fn log_synchronizer_is_valid(&self) -> bool {
        self.log_synchronizer
            .borrow()
            .as_ref()
            .is_some_and(|synchronizer| synchronizer.is_valid())
    }

    fn db(&self) -> Result<Rc<Db<F>>, FollowerError> {
        self.db.borrow().clone().ok_or(DbError::Closed.into())
    }

    async fn apply_committed_entries(
        &self,
        max_inclusive: i64,
        callback: &mut WrapperUpdateCallback,
    ) -> Result<(), FollowerError> {
        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            min_exclusive = self.commit_offset.get(),
            max_inclusive,
            head_offset = self.wal.last_offset(),
            "Apply committed entries"
        );
        if max_inclusive <= self.commit_offset.get() {
            return Ok(());
        }
        let (snapshot_generation, max_inclusive) = {
            let _lock = self.rw_mutex.read().await;
            (
                self.snapshot_generation.get(),
                max_inclusive.min(self.wal.last_offset()),
            )
        };
        while self.commit_offset.get() < max_inclusive {
            let first_appended = self
                .apply_appended_entries(snapshot_generation, max_inclusive, callback)
                .await?;
            let commit_offset = self.commit_offset.get();
            let wal_max_inclusive = max_inclusive.min(first_appended - 1);
            if wal_max_inclusive <= commit_offset {
                return Ok(());
            }
            self.apply_wal_entries(snapshot_generation, wal_max_inclusive, callback)
                .await?;
            if self.commit_offset.get() == commit_offset {
                return Ok(());
            }
        }
        Ok(())
    }

    async fn apply_appended_entries(
        &self,
        snapshot_generation: u64,
        max_inclusive: i64,
        callback: &mut WrapperUpdateCallback,
    ) -> Result<i64, FollowerError> {
        loop {
            let _lock = self.rw_mutex.read().await;
            let synchronizer = self.log_synchronizer.borrow().clone();
            let Some(synchronizer) = synchronizer.filter(|synchronizer| synchronizer.is_valid())
            else {
                return Ok(i64::MAX);
            };
            if self.snapshot_generation.get() != snapshot_generation {
                return Ok(i64::MAX);
            }
            let offset = self.commit_offset.get() + 1;
            if offset > max_inclusive {
                return Ok(i64::MAX);
            }
            let (next, first_offset) = synchronizer.appended.borrow_mut().take(offset);
            let Some(next) = next else {
                return Ok(first_offset);
            };
            self.apply_entry(&next.entry, next.entry_crc, callback)
                .await?;
        }
    }

    async fn apply_wal_entries(
        &self,
        snapshot_generation: u64,
        max_inclusive: i64,
        callback: &mut WrapperUpdateCallback,
    ) -> Result<(), FollowerError> {
        let mut reader = {
            let _lock = self.rw_mutex.read().await;
            if self.snapshot_generation.get() != snapshot_generation {
                return Ok(());
            }
            self.wal.reader(self.commit_offset.get()).map_err(|error| {
                tracing::error!(
                    namespace = self.namespace,
                    shard = self.shard,
                    %error,
                    "Error opening reader used for applying committed entries"
                );
                error
            })?
        };
        let mut buf = Vec::new();
        while reader.has_next() {
            let record = match reader.read_next(&mut buf).await {
                Ok(record) => record,
                Err(error) => {
                    tracing::error!(
                        namespace = self.namespace,
                        shard = self.shard,
                        %error,
                        "Error reading committed entry"
                    );
                    return Err(error.into());
                }
            };
            let entry = LogEntryView::decode_view(record.payload)
                .map_err(StateMachineError::InvalidEntry)?;
            tracing::debug!(
                namespace = self.namespace,
                shard = self.shard,
                offset = entry.offset,
                "Reading entry"
            );
            if entry.offset > max_inclusive {
                return Ok(());
            }
            let _lock = self.rw_mutex.read().await;
            if self.snapshot_generation.get() != snapshot_generation {
                tracing::info!(
                    namespace = self.namespace,
                    shard = self.shard,
                    offset = entry.offset,
                    "Discarded the committed entries read before the snapshot install"
                );
                return Ok(());
            }
            self.apply_entry_view(&entry, record.payload_crc, callback)
                .await?;
            if entry.offset == max_inclusive {
                return Ok(());
            }
        }
        Ok(())
    }

    async fn apply_entry(
        &self,
        entry: &LogEntry,
        entry_crc: u32,
        callback: &mut WrapperUpdateCallback,
    ) -> Result<(), FollowerError> {
        let view = LogEntryView {
            term: entry.term,
            offset: entry.offset,
            value: &entry.value,
            timestamp: entry.timestamp,
            ..LogEntryView::default()
        };
        self.apply_entry_view(&view, entry_crc, callback).await
    }

    /// Applies the committed entry that follows the commit offset, whose
    /// record in the log has the CRC `entry_crc`. The caller holds the read
    /// lock: a snapshot installed after it sets its own commit offset, which
    /// must not be moved back.
    async fn apply_entry_view(
        &self,
        entry: &LogEntryView<'_>,
        entry_crc: u32,
        callback: &mut WrapperUpdateCallback,
    ) -> Result<(), FollowerError> {
        let db = self.db()?;
        let response = &mut WriteResponse::default();
        // A split child that holds all the records of its parent applies the
        // parent's entries as they are
        let split_hash_range = self
            .split_hash_range
            .borrow()
            .clone()
            .filter(|_| db.deferred_split_filter().is_none());
        let checksum = match split_hash_range {
            Some(hash_range) => {
                apply_log_entry_with_split_filter(&db, entry, callback, &hash_range, response)
                    .await?
            }
            None => apply_log_entry(&db, entry, callback, response).await?,
        };
        self.commit_offset.set(entry.offset);
        if let Some(checksum) = checksum {
            self.metrics.checksum.record(i64::from(checksum.0));
            self.metrics.wal_checksum.record(i64::from(entry_crc));
        }
        Ok(())
    }

    fn now_millis(&self) -> u64 {
        let now = self.runtime.system_time().duration_since(UNIX_EPOCH);
        now.map_or(0, |now| now.as_millis() as u64)
    }
}

async fn state_applier<F: Fs + 'static>(fc: Weak<FollowerController<F>>) {
    let Some((cancel, cond, runtime)) = fc.upgrade().map(|fc| {
        (
            fc.cancel.clone(),
            Rc::clone(&fc.state_applier_cond),
            fc.runtime.clone(),
        )
    }) else {
        return;
    };
    let mut callback = WrapperUpdateCallback::default();
    let mut interval = INITIAL_RETRY_INTERVAL;
    loop {
        let Some(controller) = fc.upgrade() else {
            return;
        };
        let max_inclusive = controller.advertised_commit_offset.get();
        let applied = controller
            .apply_committed_entries(max_inclusive, &mut callback)
            .await;
        let waited = match applied {
            Ok(()) => {
                interval = INITIAL_RETRY_INTERVAL;
                drop(controller);
                unless_canceled(&cancel, cond.notified()).await
            }
            Err(error) => {
                let jitter = runtime.random_below(1001) as f64 / 1000.0;
                let delay = interval.mul_f64(0.5 + jitter);
                interval = interval.mul_f64(1.5).min(MAX_RETRY_INTERVAL);
                tracing::error!(
                    namespace = controller.namespace,
                    shard = controller.shard,
                    term = controller.term.get(),
                    %error,
                    retry_after = ?delay,
                    "State applier failed, retrying"
                );
                drop(controller);
                unless_canceled(&cancel, runtime.sleep(delay)).await
            }
        };
        if waited.is_none() {
            return;
        }
    }
}

/// Filters to `hash_range` the snapshot of its parent that a split child
/// installed in `db`, as Go's `filterSplitSnapshot`, and records the filter, at
/// `timestamp`, with the parent's term, for the parent's entries that the
/// child applies otherwise than as the follower of the parent, such as when it
/// replays them after a restart. The database forgets the checksum, which the
/// filter deleted.
///
/// When the term of the parent pins `FEATURE_SPLIT_DEFERRED_FILTER`, the child
/// keeps all the records of its parent until the split completes, and only
/// records the deferred filter, which it applies afterwards: the parent accepts
/// as observers only the members of a child that support the features of its
/// term, and every member gets a snapshot of the same term. The range of the
/// parent, `parent_hash_range`, if known, places the notifications that such a
/// child inherits.
async fn filter_split_snapshot<F: Fs>(
    db: &Db<F>,
    hash_range: &HashRange,
    parent_hash_range: Option<&HashRange>,
    timestamp: u64,
) -> Result<(), DbError> {
    let (parent_term, term_options) = db.read_term().await?;
    let deferred = term_options
        .features
        .iter()
        .any(|f| f.as_known() == Some(Feature::FEATURE_SPLIT_DEFERRED_FILTER));
    if deferred {
        let filter = DeferredSplitFilter {
            min_hash: hash_range.min,
            max_hash: hash_range.max,
            parent_term,
            cursor: Vec::new(),
        };
        return db
            .set_deferred_split_filter(filter, parent_hash_range, timestamp)
            .await;
    }
    filter_db_for_split(db.raw_kv(), hash_range).await?;
    db.reset_checksum();
    let filter = SplitFilter {
        min_hash: hash_range.min,
        max_hash: hash_range.max,
        parent_term,
    };
    db.set_split_filter(filter, timestamp).await
}

/// Opens the database of the shard, with the key sorting of the options of a
/// new term, if any, and reads its term and its commit offset, as Go's
/// `initDatabase`.
async fn init_database<F: Fs>(
    kv_factory: &kvstore::Factory<F>,
    namespace: &str,
    shard: i64,
    new_term_options: Option<&NewTermOptionsView<'_>>,
) -> Result<(i64, i64, Db<F>), FollowerError> {
    let key_sorting = new_term_options.and_then(|options| encoder_of(options.key_sorting));
    let db = Db::open(kv_factory, namespace, shard, key_sorting).await?;
    let read = async {
        let (term, db_term_options) = db.read_term().await?;
        let options = match new_term_options {
            Some(options) => TermOptions::of_new_term(Some(options)),
            None => db_term_options,
        };
        db.enable_notifications(options.notifications_enabled);
        let commit_offset = db.read_commit_offset().await?;
        Ok::<_, DbError>((term, commit_offset))
    }
    .await;
    match read {
        Ok((term, commit_offset)) => Ok((term, commit_offset, db)),
        Err(error) => {
            let _ = db.close().await;
            Err(error.into())
        }
    }
}

fn encoder_of(key_sorting: EnumValue<KeySortingType>) -> Option<Encoder> {
    match key_sorting.as_known() {
        Some(KeySortingType::NATURAL) => Some(Encoder::Natural),
        Some(KeySortingType::HIERARCHICAL) => Some(Encoder::Hierarchical),
        _ => None,
    }
}

async fn next_chunk(
    stream: &ShardEnd,
    context: &'static str,
) -> Result<Option<Bytes>, FollowerError> {
    match stream.next().await {
        ToShard::Message(chunk) => {
            stream.grant(1);
            Ok(Some(chunk))
        }
        ToShard::HalfClose => Ok(None),
        ToShard::Cancel => Err(unavailable(context, FollowerError::Canceled)),
    }
}

fn decode_chunk(chunk: &Bytes) -> Result<SnapshotChunkView<'_>, FollowerError> {
    SnapshotChunkView::decode_view(chunk).map_err(FollowerError::InvalidMessage)
}

fn unavailable(context: impl Into<String>, source: impl Into<FollowerError>) -> FollowerError {
    FollowerError::Unavailable {
        context: context.into(),
        source: Box::new(source.into()),
    }
}

/// What the log asks of its shard: the offset of the last entry applied to the
/// database, which its recovery and its trimming keep the entries after, and
/// the flush of the database, before the trimming removes them, as Go's
/// `FlushDatabase`.
struct DbProvider<F: Fs> {
    commit_offset: Rc<Cell<i64>>,
    controller: Rc<OnceCell<Weak<FollowerController<F>>>>,
}

impl<F: Fs + 'static> CommitOffsetProvider for DbProvider<F> {
    fn commit_offset(&self) -> i64 {
        self.commit_offset.get()
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        let Some(fc) = self.controller.get().and_then(Weak::upgrade) else {
            return Ok(());
        };
        let Ok(_lock) = fc.rw_mutex.try_read() else {
            return Err(Box::new(FollowerError::Busy));
        };
        let db = fc.db()?;
        Ok(db.flush().await?)
    }
}

/// Why the follower of a shard fails a call.
#[derive(Debug, thiserror::Error)]
pub enum FollowerError {
    /// The follower is closed, as Go's `ErrResourceConflict`.
    #[error("{}", ProtocolError::ResourceConflict)]
    Closed,
    /// The follower is closed, or installs a snapshot, as Go's
    /// `ErrResourceUnavailable`.
    #[error("{}", ProtocolError::ResourceUnavailable)]
    ResourceUnavailable,
    /// The database of the shard was replaced since a checkpoint, as Go's
    /// wrapped `ErrUnavailable`.
    #[error("the database of the shard was replaced: unavailable")]
    DatabaseReplaced,
    /// A replication stream is open, as Go's `ErrResourceConflict`.
    #[error("{}", ProtocolError::ResourceConflict)]
    Replicating,
    /// The follower changes its log or its database, and the trimming of the
    /// log doesn't wait for it, as Go's wrapped `ErrResourceConflict`.
    #[error("the follower is busy: {}", ProtocolError::ResourceConflict)]
    Busy,
    /// A truncation below the entries applied, as Go's wrapped
    /// `ErrResourceConflict`.
    #[error(
        "truncating below the commit offset. truncate-offset: {offset} - commit-offset: \
         {commit_offset}: {}",
        ProtocolError::ResourceConflict
    )]
    TruncateBelowCommitOffset {
        /// The head that the truncation asks for.
        offset: i64,
        /// The offset of the last entry applied.
        commit_offset: i64,
    },
    /// The follower has no term yet, as Go's `ErrNodeIsNotMember`.
    #[error("{}", ProtocolError::NodeIsNotMember)]
    NotMember,
    /// The term is not the follower's, or before it, as Go's
    /// `ErrInvalidTerm`.
    #[error("{}", ProtocolError::InvalidTerm)]
    InvalidTerm {
        /// The term of the call.
        term: i64,
        /// The term of the follower.
        current: i64,
    },
    /// The follower isn't in the status the call needs, as Go's
    /// `ErrInvalidStatus`.
    #[error("{}", ProtocolError::InvalidStatus)]
    InvalidStatus {
        /// The status of the follower.
        status: ServingStatus,
    },
    /// A new term pins features that this binary doesn't support, as Go's
    /// wrapped `ErrUnsupportedFeatures`.
    #[error(
        "term {term} pins features {features:?} not supported by this binary: {}",
        ProtocolError::UnsupportedFeatures
    )]
    UnsupportedFeatures {
        /// The term.
        term: i64,
        /// The features.
        features: Vec<EnumValue<Feature>>,
    },
    /// An entry that doesn't follow the last one appended: entries were lost
    /// on their way, as Go's wrapped `ErrInvalidArgument`.
    #[error(
        "entry {offset} can not immediately follow {last}: invalid argument: invalid next offset in wal"
    )]
    InvalidNextOffset {
        /// The offset of the entry.
        offset: i64,
        /// The offset of the last entry appended.
        last: i64,
    },
    /// The log, the database or a stream failed, as Go's wrapped
    /// `ErrResourceUnavailable`.
    #[error("{context}: {}; {source}", ProtocolError::ResourceUnavailable)]
    Unavailable {
        /// What failed.
        context: String,
        /// Why.
        source: Box<FollowerError>,
    },
    /// The stream ended: the follower replaced it, fenced or closed, or the
    /// leader is gone, as Go's `context.Canceled`.
    #[error("context canceled")]
    Canceled,
    /// A message of a stream doesn't decode.
    #[error("grpc: failed to unmarshal the received message: {0}")]
    InvalidMessage(#[source] DecodeError),
    /// The log failed.
    #[error("{0}")]
    Wal(#[from] WalError),
    /// The database failed.
    #[error("{0}")]
    Db(#[from] DbError),
    /// An entry of the log doesn't apply.
    #[error("{0}")]
    Apply(#[from] StateMachineError),
    /// The database failed, and so did opening it again as it was, as Go's
    /// combined errors: the follower is left without a database.
    #[error("{error}; {recovery}")]
    FailedRecovery {
        /// Why the database failed.
        error: Box<FollowerError>,
        /// Why it couldn't be opened again.
        recovery: Box<FollowerError>,
    },
}

impl FollowerError {
    fn status(&self) -> Status {
        let protocol = match self {
            FollowerError::Closed
            | FollowerError::Replicating
            | FollowerError::Busy
            | FollowerError::TruncateBelowCommitOffset { .. } => ProtocolError::ResourceConflict,
            FollowerError::NotMember => ProtocolError::NodeIsNotMember,
            FollowerError::InvalidTerm { .. } => ProtocolError::InvalidTerm,
            FollowerError::InvalidStatus { .. } => ProtocolError::InvalidStatus,
            FollowerError::UnsupportedFeatures { .. } => ProtocolError::UnsupportedFeatures,
            FollowerError::Unavailable { .. } | FollowerError::ResourceUnavailable => {
                ProtocolError::ResourceUnavailable
            }
            FollowerError::InvalidMessage(_) => {
                return Status::new(Code::Internal, self.to_string());
            }
            FollowerError::InvalidNextOffset { .. }
            | FollowerError::Canceled
            | FollowerError::Wal(_)
            | FollowerError::Db(_)
            | FollowerError::Apply(_)
            | FollowerError::FailedRecovery { .. }
            | FollowerError::DatabaseReplaced => {
                return Status::new(Code::Unknown, self.to_string());
            }
        };
        protocol.status(self.to_string(), None)
    }
}

impl From<FollowerError> for Status {
    /// The status that Go's `IntoGrpcStatusError` gives the error.
    fn from(error: FollowerError) -> Self {
        error.status()
    }
}

#[cfg(test)]
mod tests;
