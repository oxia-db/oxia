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
use std::rc::{Rc, Weak};
use std::time::UNIX_EPOCH;

use buffa::{DecodeError, EnumValue};
use oxia_common::compare::Encoder;
use oxia_common::constant::ProtocolError;
use oxia_common::feature;
use oxia_common::metric::{LatencyHistogram, labels_for_shard, new_latency_histogram};
use oxia_common::rpc::grpc::{Code, Status};
use oxia_proto::replication::{
    DeleteShardRequestView, DeleteShardResponse, EntryId, Feature, GetStatusRequestView,
    GetStatusResponse, KeySortingType, NewTermOptionsView, NewTermRequestView, NewTermResponse,
    ServingStatus, TruncateRequestView, TruncateResponse,
};
use oxia_runtime::Runtime;
use roble::Fs;
use tokio::sync::{Notify, RwLock};

use super::log_synchronizer::{LogSynchronizer, LogSynchronizerParams};
use crate::controller::lead::leader_controller::get_log_state;
use crate::controller::statemachine::StateMachineError;
use crate::db::{Db, DbError, INVALID_TERM, TermOptions, kvstore};
use crate::router::stream::ShardEnd;
use crate::wal::{self, CommitOffsetProvider, INVALID_OFFSET, Wal, WalError};

/// The follower of a shard, as Go's `followerController`: it appends to its
/// log what the leader of its term replicates to it, and acknowledges what it
/// synced. It takes the terms that the coordinator gives it, and truncates its
/// log to the head the leader of the term chose.
///
/// Its gate, as Go's lock, is the read-write lock that the changes of term,
/// of log and of database close.
pub struct FollowerController<F: Fs> {
    namespace: String,
    shard: i64,
    runtime: Runtime,
    kv_factory: Rc<kvstore::Factory<F>>,
    rw_mutex: RwLock<()>,
    closed: Cell<bool>,
    status: Rc<Cell<ServingStatus>>,
    term: Cell<i64>,
    /// The commit offset already applied in the database.
    commit_offset: Rc<Cell<i64>>,
    /// The highest commit offset advertised by the leader.
    advertised_commit_offset: Rc<Cell<i64>>,
    /// The offset of the last entry appended, and not synced yet maybe.
    last_appended_offset: Rc<Cell<i64>>,
    wal: Rc<Wal<F>>,
    /// None once closed.
    db: RefCell<Option<Rc<Db<F>>>>,
    log_synchronizer: RefCell<Option<Rc<LogSynchronizer<F>>>>,
    state_applier_cond: Rc<Notify>,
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

/// What a follower records of its appends, as Go's `followerController`.
struct Metrics {
    write_latency: Rc<LatencyHistogram>,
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
        }
    }
}

impl<F: Fs + 'static> FollowerController<F> {
    /// Opens the follower of `shard` of `namespace`, as Go's
    /// `NewFollowerController`: its database, with the key sorting of
    /// `new_term_options`, or its own without one, then its log. It is fenced
    /// if its database recorded a term, and else no member of the shard.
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
        let fc = Rc::new(FollowerController {
            namespace: namespace.to_owned(),
            shard,
            runtime,
            kv_factory,
            rw_mutex: RwLock::new(()),
            closed: Cell::new(false),
            status: Rc::new(Cell::new(status)),
            term: Cell::new(raw_term),
            commit_offset,
            advertised_commit_offset: Rc::new(Cell::new(raw_commit_offset)),
            last_appended_offset: Rc::new(Cell::new(last_appended_offset)),
            wal,
            db: RefCell::new(Some(Rc::new(db))),
            log_synchronizer: RefCell::new(None),
            state_applier_cond: Rc::new(Notify::new()),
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

    /// Closes the follower, as Go's `Close`: it ends the replication stream,
    /// and closes the log and the database. Closing it again does nothing.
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
    /// The commit offset is the highest that the leader advertised, or that of
    /// its database.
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
        let old_db = self.db.borrow_mut().take();
        let converted = async {
            close_db(old_db).await?;
            let (_, _, db) = init_database(
                &self.kv_factory,
                &self.namespace,
                self.shard,
                new_term_options,
            )
            .await?;
            *self.db.borrow_mut() = Some(Rc::new(db));
            Ok::<_, FollowerError>(())
        }
        .await;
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

    fn log_synchronizer_is_valid(&self) -> bool {
        self.log_synchronizer
            .borrow()
            .as_ref()
            .is_some_and(|synchronizer| synchronizer.is_valid())
    }

    fn db(&self) -> Result<Rc<Db<F>>, FollowerError> {
        self.db.borrow().clone().ok_or(DbError::Closed.into())
    }

    fn now_millis(&self) -> u64 {
        let now = self.runtime.system_time().duration_since(UNIX_EPOCH);
        now.map_or(0, |now| now.as_millis() as u64)
    }
}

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

/// Closes the database of the follower, if it has one that nothing else holds.
async fn close_db<F: Fs>(db: Option<Rc<Db<F>>>) -> Result<(), DbError> {
    match db.and_then(Rc::into_inner) {
        Some(db) => db.close().await,
        None => Ok(()),
    }
}

fn encoder_of(key_sorting: EnumValue<KeySortingType>) -> Option<Encoder> {
    match key_sorting.as_known() {
        Some(KeySortingType::NATURAL) => Some(Encoder::Natural),
        Some(KeySortingType::HIERARCHICAL) => Some(Encoder::Hierarchical),
        _ => None,
    }
}

fn unavailable(context: impl Into<String>, source: impl Into<FollowerError>) -> FollowerError {
    FollowerError::Unavailable {
        context: context.into(),
        source: Box::new(source.into()),
    }
}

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
    /// The log or the database failed, as Go's wrapped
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
    /// An entry of the log doesn't decode.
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
            FollowerError::Unavailable { .. } => ProtocolError::ResourceUnavailable,
            FollowerError::InvalidMessage(_) => {
                return Status::new(Code::Internal, self.to_string());
            }
            FollowerError::InvalidNextOffset { .. }
            | FollowerError::Canceled
            | FollowerError::Wal(_)
            | FollowerError::Db(_)
            | FollowerError::Apply(_)
            | FollowerError::FailedRecovery { .. } => {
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
