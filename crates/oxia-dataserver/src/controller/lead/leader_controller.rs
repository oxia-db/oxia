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

//! The leader of a shard, as `leader_controller.go` is in Go: here its life,
//! from opening the shard to leading it, with its followers, and closing it,
//! and its writes, reads and notifications.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::future::poll_fn;
use std::path::Path;
use std::pin::pin;
use std::rc::{Rc, Weak};
use std::task::{Poll, Waker};
use std::time::UNIX_EPOCH;

use buffa::{EnumValue, Message, MessageView};
use oxia_common::compare::Encoder;
use oxia_common::constant::ProtocolError;
use oxia_common::crc::Checksum;
use oxia_common::feature;
use oxia_common::metric::{
    KeyValue, LatencyHistogram, SyncGauge, Unit, labels_for_shard, new_latency_histogram,
    new_sync_gauge,
};
use oxia_common::rpc::grpc::{Code, Status};
use oxia_common::time::backoff::new_back_off;
use oxia_proto::io::oxia::proto::v1::__buffa::view::Int32HashRangeView;
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequestView, CloseSessionResponse, CreateSessionRequestView, CreateSessionResponse,
    DeleteRequest, GetResponse, GetSequenceUpdatesRequestView, Int32HashRange, ListRequestView,
    NotificationBatch, NotificationsRequestView, RangeScanRequestView, ReadRequestView,
    WriteRequest, WriteResponse,
};
use oxia_proto::proto::{
    ControlRequest, FeatureEnableRequest, LogEntryValue, RecordChecksumRequest, WriteRequests,
};
use oxia_proto::replication::__buffa::view::EntryIdView;
use oxia_proto::replication::{
    AddFollowerRequestView, BecomeLeaderRequestView, DeleteShardRequestView, EntryId, Feature,
    FreezeShardRequestView, FreezeShardResponse, GetStatusResponse, LogEntry, LogEntryView,
    NewTermRequestView, NewTermResponse, RemoveObserverRequestView, RemoveObserverResponse,
    ServingStatus, TermFeatures, TruncateRequest,
};
use oxia_runtime::{Instant, JoinHandle, Runtime};
use roble::Fs;
use tokio::sync::{Mutex, Notify, RwLock, oneshot};

use super::WrapperUpdateCallback;
use super::follower_cursor::FollowerCursor;
use super::quorum_ack_tracker::{ProgressWaiter, QuorumAckError, QuorumAckTracker};
use super::secondary_indexes::{
    IndexGetBuf, secondary_index_get, secondary_index_list, secondary_index_range_scan,
};
use super::session_manager::{SessionError, Sessions, read_sessions};
use crate::controller::statemachine::proposal::{ApplyResponse, Proposal as LogProposal};
use crate::controller::statemachine::{StateMachineError, apply_log_entry};
use crate::db::kvstore::GetBuf;
use crate::db::{
    Checkpoint, Db, DbError, INVALID_TERM, NotificationBatches, SequenceWaiter, TermOptions,
    kvstore,
};
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::wal::{self, CommitOffsetProvider, INVALID_OFFSET, Wal, WalError};

// Go's `split_deferred_filter.go` holds methods of the leader controller: its
// port is a child of this module, for the controller's private state, in the
// file next to this one, where Go has it
#[path = "split_deferred_filter.rs"]
pub(super) mod split_deferred_filter;

/// The value of a log entry with no operation: a write request without any,
/// which only advances the commit offset, as Go's `NoOpValue`. A leader appends
/// one for its term, to commit the entries of the earlier terms.
const NO_OP_VALUE: &[u8] = &[0x0a, 0x02, 0x0a, 0x00];

/// The deletions of the ephemeral records whose session is gone that a new
/// leader proposes in one entry, as Go's `orphanedEphemeralsBatchSize`.
const ORPHANED_EPHEMERALS_BATCH_SIZE: usize = 1000;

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
/// appended to the log and queued for the task that applies the committed
/// entries, in their order, with no other proposal in between. The writer then
/// syncs the log, and waits for its entry to be applied.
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
    this: Weak<Self>,
    namespace: String,
    shard: i64,
    runtime: Runtime,
    /// The calls to the followers.
    rpc: Rc<R>,
    kv_factory: Rc<kvstore::Factory<F>>,
    /// The database, until the shard closes.
    db: RefCell<Option<Rc<Db<F>>>>,
    wal: Rc<Wal<F>>,
    /// The offset of the last entry applied to the database, which the trimming
    /// of the log keeps the entries after.
    applied_offset: Rc<Cell<i64>>,
    /// The gate of the changes of term and of role.
    role: RwLock<()>,
    /// The turn of the proposals, which take their offsets and are appended to
    /// the log one at a time, as Go's `proposeMu`.
    proposing: Mutex<()>,
    /// The reads in flight, which the close waits for.
    reads: Reads,
    /// What the changes of term and of role change. No borrow of it is held
    /// across a wait.
    state: RefCell<State>,
    metrics: Rc<Metrics>,
}

/// What a leader records of its writes and of its checksums, as Go's
/// `leaderController`: a replica that diverges shows in the checksums.
#[derive(Debug)]
struct Metrics {
    write_latency: LatencyHistogram,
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
    fn record_checksums(&self, checksum: Checksum, entry_crc: u32) {
        self.checksum.record(i64::from(checksum.0));
        self.wal_checksum.record(i64::from(entry_crc));
    }
}
#[derive(Debug)]
struct State {
    status: ServingStatus,
    term: i64,
    term_options: TermOptions,
    replication_factor: u32,
    /// The head of the log when the shard started to lead the term, which the
    /// truncation of the followers compares theirs with.
    leader_election_head_entry_id: EntryId,
    /// The cursors of the followers of the term, by name.
    followers: HashMap<String, FollowerCursor>,
    /// The cursors of the observers of the term, such as the members of a
    /// split child, by the name of the observer and its shard, as Go's
    /// `observers`.
    observers: HashMap<String, FollowerCursor>,
    /// What leads the term, while the shard leads it.
    leading: Option<Leading>,
    /// Whether the leader refuses the new proposals, for a split, until a
    /// new term or an unfreeze, as Go's `frozen`.
    frozen: bool,
}

#[derive(Debug)]
struct Leading {
    tracker: Rc<QuorumAckTracker>,
    proposals: Rc<Proposals>,
    /// The task that applies the committed entries.
    applier: JoinHandle<()>,
    sessions: Rc<Sessions>,
    /// The task that expires the sessions.
    expiry: JoinHandle<()>,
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
    /// - Those of [`wal::Factory::new_wal`].
    pub async fn open(
        kv_factory: &Rc<kvstore::Factory<F>>,
        wal_factory: &wal::Factory<F>,
        runtime: Runtime,
        rpc: Rc<R>,
        namespace: &str,
        shard: i64,
        key_sorting: Option<Encoder>,
    ) -> Result<Rc<Self>, LeaderError> {
        let db = Rc::new(Db::open(kv_factory, namespace, shard, key_sorting).await?);
        let applied_offset = Rc::new(Cell::new(db.read_commit_offset().await?));
        // Read before the log opens, unlike Go: a failure then leaves no log
        // with its trimming running
        let (term, term_options) = db.read_term().await?;
        let wal = wal_factory
            .new_wal(
                namespace,
                shard,
                DbProvider {
                    db: Rc::downgrade(&db),
                    applied_offset: Rc::clone(&applied_offset),
                },
            )
            .await?;
        db.enable_notifications(term_options.notifications_enabled);
        let status = if term == INVALID_TERM {
            ServingStatus::NOT_MEMBER
        } else {
            ServingStatus::FENCED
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
            applied_offset,
            role: RwLock::new(()),
            proposing: Mutex::new(()),
            reads: Reads::default(),
            state: RefCell::new(State {
                status,
                term,
                term_options,
                replication_factor: 0,
                leader_election_head_entry_id: invalid_entry_id(),
                followers: HashMap::new(),
                observers: HashMap::new(),
                leading: None,
                frozen: false,
            }),
            metrics: Rc::new(Metrics::new(namespace, shard)),
        }))
    }

    /// The status of the shard.
    pub fn status(&self) -> ServingStatus {
        self.state.borrow().status
    }

    /// The term of the shard, or [`INVALID_TERM`] before the first one.
    pub fn term(&self) -> i64 {
        self.state.borrow().term
    }

    /// Fences the shard in the term of `request`, as Go's `NewTerm`: it
    /// records the term, with its options, stops leading the term before, and
    /// returns the head of its log and the commit offset of its database, for
    /// the election.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::Closed`]: the shard is closed.
    /// - [`LeaderError::InvalidTerm`]: the term is before the shard's.
    /// - [`LeaderError::InvalidStatus`]: the term is the shard's, which it
    ///   left the fence of.
    /// - [`LeaderError::UnsupportedFeatures`]: the term pins features that
    ///   this binary doesn't support.
    /// - Those of the database and of the log, which leave the shard fenced
    ///   or not.
    pub async fn new_term(
        &self,
        request: &NewTermRequestView<'_>,
    ) -> Result<NewTermResponse, LeaderError> {
        let _role = self.role.write().await;
        if self.db.borrow().is_none() {
            return Err(LeaderError::Closed);
        }
        let term = request.term;
        {
            let state = self.state.borrow();
            if term < state.term {
                return Err(LeaderError::InvalidTerm {
                    term,
                    current: state.term,
                });
            }
            if term == state.term && state.status != ServingStatus::FENCED {
                return Err(LeaderError::InvalidStatus {
                    status: state.status,
                });
            }
        }
        let options = request.options.as_option();
        let unsupported = feature::unsupported(
            options
                .into_iter()
                .flat_map(|options| options.features.iter().copied()),
        );
        if !unsupported.is_empty() {
            tracing::warn!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                ?unsupported,
                "Rejecting new term: it pins features not supported by this binary"
            );
            return Err(LeaderError::UnsupportedFeatures {
                term,
                features: unsupported,
            });
        }

        let term_options = TermOptions::of_new_term(options);
        self.db()?
            .update_term(term, &term_options, self.now_millis())
            .await?;
        self.db()?
            .enable_notifications(term_options.notifications_enabled);
        self.stop_leading().await;
        {
            let mut state = self.state.borrow_mut();
            state.term = term;
            state.term_options = term_options;
            state.status = ServingStatus::FENCED;
            state.replication_factor = 0;
            // A leader of a new term doesn't keep the freeze of an aborted split
            state.frozen = false;
        }

        // The head is the last entry synced: wait for the syncs in progress,
        // so that it covers every entry of the log
        self.wal.sync().await?;
        let (head_entry_id, commit_offset) = self.log_state().await?;
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term,
            head_term = head_entry_id.term,
            head_offset = head_entry_id.offset,
            commit_offset,
            "Leader successfully initialized in new term"
        );
        Ok(NewTermResponse {
            head_entry_id: head_entry_id.into(),
            features_enabled: self.db()?.features().iter().map(EnumValue::from).collect(),
            commit_offset: Some(commit_offset),
            ..NewTermResponse::default()
        })
    }

    /// Leads the shard in its term, as Go's `BecomeLeader`: it attaches a
    /// cursor to each follower of the request, after it truncates the
    /// follower's log where it diverges from its own, commits the entries of
    /// its log, with an entry of its term if some aren't yet, applies to the
    /// database the ones it doesn't hold, and serves the shard from then on.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::Closed`]: the shard is closed.
    /// - [`LeaderError::InvalidStatus`]: the shard isn't fenced.
    /// - [`LeaderError::InvalidTerm`]: the term isn't the shard's, or a
    ///   follower's head entry has a later term than the leader's.
    /// - [`LeaderError::FollowerAhead`]: a follower committed entries that the
    ///   leader doesn't have.
    /// - [`LeaderError::Rpc`]: the truncation of a follower failed.
    /// - [`LeaderError::Tracker`]: the request has more followers than its
    ///   replication factor has room for.
    /// - [`LeaderError::MissingFeatures`]: the database enabled features that
    ///   the ensemble doesn't support.
    /// - Those of the database and of the log, and of the entries that don't
    ///   apply.
    ///
    /// - [`LeaderError::Cancelled`]: `cancelled` completed while the leader
    ///   waited for its followers to commit, as the context of Go's call.
    ///
    /// The shard stays fenced on a failure.
    pub async fn become_leader(
        &self,
        request: &BecomeLeaderRequestView<'_>,
        cancelled: impl Future<Output = ()>,
    ) -> Result<(), LeaderError> {
        let _role = self.role.write().await;
        if self.db.borrow().is_none() {
            return Err(LeaderError::Closed);
        }
        {
            let state = self.state.borrow();
            if state.status != ServingStatus::FENCED {
                return Err(LeaderError::InvalidStatus {
                    status: state.status,
                });
            }
            if request.term != state.term {
                return Err(LeaderError::InvalidTerm {
                    term: request.term,
                    current: state.term,
                });
            }
        }
        if let Err(error) = self.lead(request, cancelled).await {
            self.stop_leading().await;
            let mut state = self.state.borrow_mut();
            state.status = ServingStatus::FENCED;
            state.replication_factor = 0;
            return Err(error);
        }
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term = request.term,
            "Started leading the shard"
        );
        Ok(())
    }

    async fn lead(
        &self,
        request: &BecomeLeaderRequestView<'_>,
        cancelled: impl Future<Output = ()>,
    ) -> Result<(), LeaderError> {
        let term = request.term;
        let head = self.last_entry_id().await?;
        self.state.borrow_mut().leader_election_head_entry_id = head.clone();
        let db_commit_offset = self.db()?.read_commit_offset().await?;
        // A leader seeded from a snapshot has an empty log while its database
        // holds the entries up to the snapshot: its entries continue after them
        let head_offset = head.offset.max(db_commit_offset);
        let tracker = Rc::new(QuorumAckTracker::new(
            request.replication_factor,
            head_offset,
            db_commit_offset,
        ));
        let labels = labels_for_shard(&self.namespace, self.shard);
        tracker.report_offsets(
            new_sync_gauge(
                "oxia_server_leader_head_offset",
                "The current head offset",
                Unit::NONE,
                &labels,
            ),
            new_sync_gauge(
                "oxia_server_leader_commit_offset",
                "The current commit offset",
                Unit::NONE,
                &labels,
            ),
        );
        let mut waiter = tracker.waiter();
        for (follower, head_entry_id) in request.follower_maps.iter_unique() {
            let commit_offset = request.follower_commit_offsets.get(follower).copied();
            self.add_follower_cursor(&tracker, follower, entry_id(head_entry_id), commit_offset)
                .await?;
        }
        let mut commit_offset = head.offset;
        if head_offset > db_commit_offset {
            commit_offset = tracker.next_offset();
            self.wal
                .append(&LogEntry {
                    term,
                    offset: commit_offset,
                    value: NO_OP_VALUE.to_vec(),
                    timestamp: self.now_millis(),
                    ..LogEntry::default()
                })
                .await?;
            tracker.advance_head_offset(commit_offset);
        }
        let mut committed = pin!(waiter.wait_for_commit_offset(commit_offset));
        let mut cancelled = pin!(cancelled);
        poll_fn(|cx| {
            if let Poll::Ready(committed) = committed.as_mut().poll(cx) {
                return Poll::Ready(committed.map_err(LeaderError::from));
            }
            cancelled
                .as_mut()
                .poll(cx)
                .map(|()| Err(LeaderError::Cancelled))
        })
        .await?;
        self.apply_all_entries(db_commit_offset).await?;
        let stored_sessions = read_sessions(&*self.db()?).await.inspect_err(|error| {
            tracing::error!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                %error,
                "Failed to initialize session manager"
            );
        })?;

        let enabled = self.db()?.features().iter().map(EnumValue::from);
        let supported: Vec<_> = request.features_supported.iter().copied().collect();
        let missing: Vec<_> = enabled.filter(|f| !supported.contains(f)).collect();
        if !missing.is_empty() {
            tracing::warn!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                ?missing,
                "Refusing to lead: the ensemble does not support features already enabled on the shard"
            );
            return Err(LeaderError::MissingFeatures {
                term,
                features: missing,
            });
        }

        let proposals = Rc::new(Proposals::default());
        let applier = self.runtime.spawn(apply_committed(Applying {
            namespace: self.namespace.clone(),
            shard: self.shard,
            term,
            runtime: self.runtime.clone(),
            wal: Rc::clone(&self.wal),
            db: self.db()?,
            proposals: Rc::clone(&proposals),
            waiter: tracker.waiter(),
            applied_offset: Rc::clone(&self.applied_offset),
            metrics: Rc::clone(&self.metrics),
        }));
        let labels = labels_for_shard(&self.namespace, self.shard);
        let sessions = Rc::new(Sessions::new(self.runtime.clone(), &labels));
        let orphaned_ephemerals = sessions.initialize(stored_sessions);
        let expiry = self
            .runtime
            .spawn(Rc::clone(&sessions).expiry_loop(Weak::clone(&self.this)));
        {
            let mut state = self.state.borrow_mut();
            state.replication_factor = request.replication_factor;
            state.status = ServingStatus::LEADER;
            state.leading = Some(Leading {
                tracker,
                proposals,
                applier,
                sessions,
                expiry,
            });
        }
        // The features are enabled ahead of every write of the term: its
        // entries are applied with the same features throughout
        let enabled = self.db()?.features();
        let disabled: Vec<_> = request
            .features_supported
            .iter()
            .copied()
            .filter(|f| feature::supported(*f).is_some_and(|f| !enabled.contains(f)))
            .collect();
        if !disabled.is_empty() {
            let enable = FeatureEnableRequest {
                features: disabled,
                ..FeatureEnableRequest::default()
            };
            let value = LogEntryValue {
                value: ControlRequest {
                    value: enable.into(),
                    ..ControlRequest::default()
                }
                .into(),
                ..LogEntryValue::default()
            };
            let value = value.encode_to_vec();
            self.propose(|_| value, None).await?;
            self.sync().await?;
        }
        self.propose_orphaned_ephemerals_delete(term, orphaned_ephemerals)
            .await;
        self.start_deferred_split_filter(term, self.applied_offset.get());
        Ok(())
    }

    /// Proposes the deletion of the ephemeral records whose session is gone,
    /// as Go's `proposeOrphanedEphemeralsDeleteLocked`: in batches, without
    /// waiting for them to be applied. A failure is only logged: the next
    /// leader finds the records again.
    async fn propose_orphaned_ephemerals_delete(&self, term: i64, keys: Vec<Vec<u8>>) {
        if keys.is_empty() {
            return;
        }
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term,
            count = keys.len(),
            "Deleting the ephemeral records of sessions that are gone"
        );
        let mut keys = keys.into_iter();
        let mut result = Ok(());
        while result.is_ok() {
            let deletes: Vec<_> = keys
                .by_ref()
                .take(ORPHANED_EPHEMERALS_BATCH_SIZE)
                .map(|key| DeleteRequest {
                    key,
                    ..DeleteRequest::default()
                })
                .collect();
            if deletes.is_empty() {
                result = self.sync().await;
                break;
            }
            let value = write_entry_value(WriteRequest {
                shard: Some(self.shard),
                deletes,
                ..WriteRequest::default()
            });
            result = self.propose(|_| value, None).await.map(drop);
        }
        if let Err(error) = result {
            tracing::warn!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                %error,
                "Failed to delete the ephemeral records of sessions that are gone"
            );
        }
    }

    /// Writes `request`, as Go's `Write`: it appends it to the log, and
    /// answers once it is applied to the database.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - [`LeaderError::EntryTooLarge`]: the write doesn't fit in a segment of
    ///   the log.
    /// - [`LeaderError::Db`] with [`DbError::WriteRejected`]: the write was
    ///   rejected, and applied with no effect.
    /// - [`LeaderError::NotApplied`]: the term ended before it was applied,
    ///   as it or an entry before it kept failing to apply: the next leader
    ///   applies it.
    /// - Those of the log.
    pub async fn write(&self, request: WriteRequest) -> Result<WriteResponse, LeaderError> {
        self.propose_write(request).await?.await
    }

    /// Appends `request` to the log, as [`write`](Self::write) does, and
    /// returns what waits for it to be applied: the writes proposed one after
    /// the other are applied, and answered, in that order, as Go's write
    /// stream answers them.
    ///
    /// # Errors
    ///
    /// Those of [`write`](Self::write), when it appends, and then when it
    /// waits.
    pub async fn propose_write(
        &self,
        request: WriteRequest,
    ) -> Result<impl Future<Output = Result<WriteResponse, LeaderError>> + '_, LeaderError> {
        let value = write_entry_value(request);
        let (answer, answered) = oneshot::channel();
        let offset = {
            let _role = self.role.read().await;
            self.propose(|_| value, Some(answer)).await?
        };
        Ok(async move {
            self.sync().await?;
            answered
                .await
                .unwrap_or(Err(LeaderError::NotApplied { offset }))
        })
    }

    /// Writes the request that `request` gives for the offset of its entry,
    /// for `sessions`, and waits for it to be applied, as Go's `writeBlock`.
    /// It fails with [`LeaderError::NotLeader`] once `sessions` is stopped,
    /// which a new term or the close of the shard does with the gate held:
    /// no write of a stopped manager is appended.
    pub(super) async fn write_block(
        &self,
        sessions: &Sessions,
        request: impl FnOnce(i64) -> WriteRequest,
    ) -> Result<WriteResponse, LeaderError> {
        let (answer, answered) = oneshot::channel();
        let offset = {
            let _role = self.role.read().await;
            if sessions.is_stopped() {
                return Err(LeaderError::NotLeader);
            }
            let shard = self.shard;
            let value = |offset| {
                write_entry_value(WriteRequest {
                    shard: Some(shard),
                    ..request(offset)
                })
            };
            self.propose(value, Some(answer)).await?
        };
        self.sync().await?;
        answered
            .await
            .unwrap_or(Err(LeaderError::NotApplied { offset }))
    }

    /// Proposes a `RecordChecksumRequest`, as Go's `ProposeRecordChecksum`:
    /// each replica that applies it has the checksum of its database at the
    /// same offset. It logs whether the entry was applied, and fails no
    /// caller.
    pub async fn propose_record_checksum(&self) {
        let term = self.term();
        match self.record_checksum().await {
            Ok(()) => tracing::debug!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                "Recorded checksum"
            ),
            Err(error) => tracing::warn!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                %error,
                "Failed to record checksum"
            ),
        }
    }

    async fn record_checksum(&self) -> Result<(), LeaderError> {
        let value = LogEntryValue {
            value: ControlRequest {
                value: RecordChecksumRequest::default().into(),
                ..ControlRequest::default()
            }
            .into(),
            ..LogEntryValue::default()
        };
        let (answer, answered) = oneshot::channel();
        let offset = {
            let _role = self.role.read().await;
            self.propose(|_| value.encode_to_vec(), Some(answer))
                .await?
        };
        self.sync().await?;
        answered
            .await
            .unwrap_or(Err(LeaderError::NotApplied { offset }))
            .map(drop)
    }

    /// Appends the entry of the value that `value` gives for its offset to
    /// the log, and queues it to be applied, as Go's `proposeLocked`. The
    /// caller holds the gate.
    async fn propose(
        &self,
        value: impl FnOnce(i64) -> Vec<u8>,
        answer: Option<Answer>,
    ) -> Result<i64, LeaderError> {
        let _turn = self.proposing.lock().await;
        let proposed_at = self.runtime.now();
        let (entry, tracker, proposals) = {
            let state = self.state.borrow();
            let leading = state
                .leading
                .as_ref()
                .filter(|_| state.status == ServingStatus::LEADER)
                .ok_or(LeaderError::NotLeader)?;
            if state.frozen {
                // The clients route their writes again, to the split children
                // once the split completes
                return Err(LeaderError::NotLeader);
            }
            let offset = leading.tracker.peek_next_offset();
            let entry = LogEntry {
                term: state.term,
                offset,
                value: value(offset),
                timestamp: self.now_millis(),
                ..LogEntry::default()
            };
            (
                entry,
                Rc::clone(&leading.tracker),
                Rc::clone(&leading.proposals),
            )
        };
        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            term = entry.term,
            offset = entry.offset,
            timestamp = entry.timestamp,
            "Appending proposal to WAL"
        );
        let (size, max) = (entry.encoded_len() as usize, self.wal.max_entry_size());
        if size > max {
            return Err(LeaderError::EntryTooLarge { size, max });
        }
        let record_latency = || {
            let latency = self.runtime.now() - proposed_at;
            self.metrics.write_latency.record(latency);
        };
        let crc = self
            .wal
            .append_async(&entry, None)
            .await
            .inspect_err(|_| record_latency())?;
        // Only once appended: an entry that fails to append takes no offset
        let offset = tracker.next_offset();
        proposals.push(Proposal {
            entry,
            crc,
            proposed_at,
            answer,
        });
        Ok(offset)
    }

    /// Syncs the log, and advances the head offset to the entries synced.
    async fn sync(&self) -> Result<(), LeaderError> {
        self.wal.sync().await?;
        if let Some(leading) = &self.state.borrow().leading {
            leading.tracker.advance_head_offset(self.wal.last_offset());
        }
        Ok(())
    }

    /// Stops leading the term: the entries not applied yet fail, and are left
    /// to the next leader, and the cursors of the followers close.
    async fn stop_leading(&self) {
        let leading = self.state.borrow_mut().leading.take();
        if let Some(leading) = leading {
            // The expiry task can be waiting for the gate, to delete the
            // sessions: it ends on its own once it sees them stopped
            leading.sessions.stop();
            leading.expiry.detach();
            leading.proposals.close();
            leading.tracker.close();
            leading.applier.await;
        }
        let followers = std::mem::take(&mut self.state.borrow_mut().followers);
        for (_, cursor) in followers {
            cursor.close().await;
        }
        let observers = std::mem::take(&mut self.state.borrow_mut().observers);
        for (_, cursor) in observers {
            cursor.close().await;
        }
    }

    /// Attaches a follower to the shard that leads its term, as Go's
    /// `AddFollower`: once it truncates the follower's log where it diverges
    /// from its own, a cursor sends the follower the entries it misses. A
    /// follower already attached is left as it is.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::InvalidTerm`]: the term isn't the shard's, or the
    ///   follower's head entry has a later term than the leader's.
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - [`LeaderError::FollowerMissingFeatures`]: the follower doesn't
    ///   support the features that the shard requires.
    /// - [`LeaderError::AllFollowersAttached`]: the replication factor has no
    ///   room for another follower.
    /// - [`LeaderError::FollowerAhead`]: the follower committed entries that
    ///   the leader doesn't have.
    /// - [`LeaderError::Rpc`]: the truncation of the follower failed.
    /// - Those of the log.
    pub async fn add_follower(
        &self,
        request: &AddFollowerRequestView<'_>,
    ) -> Result<(), LeaderError> {
        let _role = self.role.write().await;
        let follower = String::from_utf8_lossy(request.follower_name);
        let tracker = {
            let state = self.state.borrow();
            if request.term != state.term {
                return Err(LeaderError::InvalidTerm {
                    term: request.term,
                    current: state.term,
                });
            }
            let Some(leading) = state
                .leading
                .as_ref()
                .filter(|_| state.status == ServingStatus::LEADER)
            else {
                return Err(LeaderError::NotLeader);
            };
            if let Some(features) = request.follower_features.as_option() {
                let mut required: Vec<_> = state.term_options.features.clone();
                required.extend(self.db()?.features().iter().map(EnumValue::from));
                required.sort_by_key(EnumValue::to_i32);
                required.dedup();
                let supported: Vec<_> = features.supported.iter().copied().collect();
                let missing: Vec<_> = required
                    .into_iter()
                    .filter(|f| !supported.contains(f))
                    .collect();
                if !missing.is_empty() {
                    tracing::warn!(
                        namespace = self.namespace,
                        shard = self.shard,
                        %follower,
                        term = request.term,
                        ?missing,
                        "Rejecting follower: it does not support features required by the shard"
                    );
                    return Err(LeaderError::FollowerMissingFeatures {
                        follower: follower.into_owned(),
                        features: missing,
                    });
                }
            }
            let tracker = Rc::clone(&leading.tracker);
            if !request.observer {
                if state.followers.contains_key(&*follower) {
                    return Ok(());
                }
                if state.followers.len() == state.replication_factor as usize - 1 {
                    return Err(LeaderError::AllFollowersAttached);
                }
            }
            tracker
        };
        if request.observer {
            return self
                .add_observer_follower(request, &follower, &tracker)
                .await;
        }
        let head = entry_id_of(request.follower_head_entry_id.as_option());
        self.add_follower_cursor(&tracker, &follower, head, request.follower_commit_offset)
            .await
    }

    /// Attaches the cursor of `follower`, whose log ends at `head`, once it
    /// is truncated where it diverges from the leader's, as Go's
    /// `addFollower`.
    async fn add_follower_cursor(
        &self,
        tracker: &Rc<QuorumAckTracker>,
        follower: &str,
        head: EntryId,
        commit_offset: Option<i64>,
    ) -> Result<(), LeaderError> {
        let (term, advertise_commit) = {
            let state = self.state.borrow();
            let advertise = state
                .term_options
                .features
                .iter()
                .any(|f| f.as_known() == Some(Feature::FEATURE_COMMIT_ADVERTISEMENT));
            (state.term, advertise)
        };
        let head = self
            .truncate_follower_if_needed(tracker, follower, self.shard, &head, commit_offset)
            .await
            .inspect_err(|error| {
                tracing::warn!(
                    namespace = self.namespace,
                    shard = self.shard,
                    follower,
                    follower_head_term = head.term,
                    follower_head_offset = head.offset,
                    term,
                    %error,
                    "Failed to truncate follower"
                );
            })?;
        let cursor = FollowerCursor::new(
            &self.runtime,
            follower,
            term,
            &self.namespace,
            self.shard,
            Rc::clone(&self.rpc),
            tracker,
            Rc::clone(&self.wal),
            self.db()?,
            head.offset,
            advertise_commit,
        )
        .inspect_err(|error| {
            tracing::error!(
                namespace = self.namespace,
                shard = self.shard,
                follower,
                term,
                %error,
                "Failed to create follower cursor"
            );
        })?;
        let mut state = self.state.borrow_mut();
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term,
            leader_election_head_term = state.leader_election_head_entry_id.term,
            leader_election_head_offset = state.leader_election_head_entry_id.offset,
            follower,
            follower_head_term = head.term,
            follower_head_offset = head.offset,
            head_offset = self.wal.last_offset(),
            "Added follower"
        );
        cursor.report_ack_offset(
            self.ack_offset_gauge("oxia_server_follower_ack_offset_count", follower.to_owned()),
        );
        state.followers.insert(follower.to_owned(), cursor);
        Ok(())
    }

    /// Attaches an observer, as Go's `addObserverFollower`: the member of the
    /// shard of the request's target, such as a split child, or of this shard
    /// without one. A node can observe for several shards, each with a cursor.
    /// An observer already attached is left as it is.
    async fn add_observer_follower(
        &self,
        request: &AddFollowerRequestView<'_>,
        follower: &str,
        tracker: &Rc<QuorumAckTracker>,
    ) -> Result<(), LeaderError> {
        if request.split_hash_range.as_option().is_some()
            && self.db()?.deferred_split_filter().is_some()
        {
            return Err(LeaderError::SplitFilterPending);
        }
        let target_shard = request.target_shard.unwrap_or(self.shard);
        let observer_key = format!("{follower}:{target_shard}");
        if self.state.borrow().observers.contains_key(&observer_key) {
            return Ok(());
        }
        let head = entry_id_of(request.follower_head_entry_id.as_option());
        self.add_observer(
            tracker,
            observer_key,
            follower,
            head,
            target_shard,
            request.split_hash_range.as_option(),
            request.split_parent_hash_range.as_option(),
        )
        .await
    }

    /// Attaches the cursor of the observer `follower` of `target_shard`, whose
    /// log ends at `head`, once it is truncated where it diverges from the
    /// leader's, as Go's `addObserver`. The cursor streams in the leader's
    /// term, which the coordinator fences the child with.
    #[allow(clippy::too_many_arguments)]
    async fn add_observer(
        &self,
        tracker: &Rc<QuorumAckTracker>,
        observer_key: String,
        follower: &str,
        head: EntryId,
        target_shard: i64,
        split_hash_range: Option<&Int32HashRangeView<'_>>,
        split_parent_hash_range: Option<&Int32HashRangeView<'_>>,
    ) -> Result<(), LeaderError> {
        let term = self.term();
        // The commit offset of an observer is of the shard it observes for,
        // not of the leader's
        let head = self
            .truncate_follower_if_needed(tracker, follower, target_shard, &head, None)
            .await
            .inspect_err(|error| {
                tracing::error!(
                    namespace = self.namespace,
                    shard = self.shard,
                    follower,
                    follower_head_term = head.term,
                    follower_head_offset = head.offset,
                    term,
                    %error,
                    "Failed to truncate observer follower"
                );
            })?;
        let range = |view: &Int32HashRangeView<'_>| Int32HashRange {
            min_hash_inclusive: view.min_hash_inclusive,
            max_hash_inclusive: view.max_hash_inclusive,
            ..Int32HashRange::default()
        };
        let split_hash_range = split_hash_range.map(range);
        let split_parent_hash_range = split_parent_hash_range.map(range);
        let cursor = FollowerCursor::new_observer(
            &self.runtime,
            follower,
            term,
            &self.namespace,
            target_shard,
            Rc::clone(&self.rpc),
            tracker,
            Rc::clone(&self.wal),
            self.db()?,
            head.offset,
            split_hash_range.as_ref(),
            split_parent_hash_range.as_ref(),
        );
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            follower,
            follower_head_term = head.term,
            follower_head_offset = head.offset,
            head_offset = self.wal.last_offset(),
            term,
            "Added observer follower"
        );
        cursor.report_ack_offset(self.ack_offset_gauge(
            "oxia_server_observer_ack_offset_count",
            observer_key.clone(),
        ));
        self.state
            .borrow_mut()
            .observers
            .insert(observer_key, cursor);
        Ok(())
    }

    /// The head of `follower`'s log once it is truncated where it diverges
    /// from the leader's, as Go's `truncateFollowerIfNeeded`: the invalid
    /// entry id when the follower can only get a snapshot.
    async fn truncate_follower_if_needed(
        &self,
        tracker: &QuorumAckTracker,
        follower: &str,
        shard: i64,
        head: &EntryId,
        commit_offset: Option<i64>,
    ) -> Result<EntryId, LeaderError> {
        let (term, leader_head) = {
            let state = self.state.borrow();
            (state.term, state.leader_election_head_entry_id.clone())
        };
        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            term,
            follower,
            leader_head_term = leader_head.term,
            leader_head_offset = leader_head.offset,
            follower_head_term = head.term,
            follower_head_offset = head.offset,
            follower_commit_offset = ?commit_offset,
            "Needs truncation?"
        );
        if let Some(commit_offset) = commit_offset
            && commit_offset > tracker.head_offset()
        {
            return Err(LeaderError::FollowerAhead {
                follower_commit_offset: commit_offset,
                leader_head_offset: tracker.head_offset(),
            });
        }
        if head.term == INVALID_TERM {
            if self.can_stream_after(tracker, head.offset) {
                return Ok(head.clone());
            }
            return Ok(invalid_entry_id());
        }
        if leader_head.term == INVALID_TERM && head.offset <= tracker.commit_offset() {
            return Ok(invalid_entry_id());
        }
        if head.term == leader_head.term && head.offset <= leader_head.offset {
            return Ok(head.clone());
        }
        if head.term > leader_head.term {
            return Err(LeaderError::InvalidTerm {
                term: head.term,
                current: leader_head.term,
            });
        }
        let mut last_entry_in_follower_term =
            get_highest_entry_of_term(&self.wal, head.term).await?;
        if head.term == last_entry_in_follower_term.term
            && head.offset <= last_entry_in_follower_term.offset
        {
            tracing::debug!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                follower,
                "No need to truncate follower"
            );
            return Ok(head.clone());
        }
        if let Some(commit_offset) = commit_offset {
            let follower_committed_offset = commit_offset.min(head.offset);
            if follower_committed_offset > last_entry_in_follower_term.offset {
                let wal_first_offset = self.wal.first_offset();
                if follower_committed_offset + 1 < wal_first_offset {
                    tracing::info!(
                        namespace = self.namespace,
                        shard = self.shard,
                        term,
                        follower,
                        commit_offset,
                        wal_first_offset,
                        "Follower is behind the wal of the leader, sending a snapshot"
                    );
                    return Ok(invalid_entry_id());
                }
                if head.offset == follower_committed_offset {
                    return Ok(head.clone());
                }
                last_entry_in_follower_term = EntryId {
                    term: INVALID_TERM,
                    offset: follower_committed_offset,
                    ..EntryId::default()
                };
            }
        } else if last_entry_in_follower_term.offset == INVALID_OFFSET
            && self.wal.first_offset() != 0
            && tracker.commit_offset() != INVALID_OFFSET
        {
            tracing::info!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                follower,
                wal_first_offset = self.wal.first_offset(),
                "Follower is behind the wal of the leader, sending a snapshot"
            );
            return Ok(invalid_entry_id());
        }
        let request = TruncateRequest {
            namespace: self.namespace.as_bytes().to_vec(),
            shard,
            term,
            head_entry_id: last_entry_in_follower_term.into(),
            ..TruncateRequest::default()
        };
        let response = self.rpc.truncate(follower, &request).await?;
        let head = (*response.head_entry_id).clone();
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term,
            follower,
            follower_head_term = head.term,
            follower_head_offset = head.offset,
            "Truncated follower"
        );
        Ok(head)
    }

    /// Whether the leader can bring up to date, with the entries of its log,
    /// a follower whose database holds the committed entries up to `offset`,
    /// and that has no other entry, as Go's `canStreamAfter`.
    fn can_stream_after(&self, tracker: &QuorumAckTracker, offset: i64) -> bool {
        let commit_offset = tracker.commit_offset();
        if offset == INVALID_OFFSET || offset > commit_offset {
            return false;
        }
        let wal_first_offset = self.wal.first_offset();
        if wal_first_offset == INVALID_OFFSET {
            return offset == commit_offset;
        }
        offset + 1 >= wal_first_offset
    }

    /// Detaches the observer `follower_name` of `target_shard`, as Go's
    /// `RemoveObserver`: its cursor closes. One not attached is left as it is.
    ///
    /// # Errors
    ///
    /// [`LeaderError::InvalidTerm`]: the term isn't the shard's.
    pub async fn remove_observer(
        &self,
        request: &RemoveObserverRequestView<'_>,
    ) -> Result<RemoveObserverResponse, LeaderError> {
        let _role = self.role.write().await;
        let term = self.term();
        if request.term != term {
            return Err(LeaderError::InvalidTerm {
                term: request.term,
                current: term,
            });
        }
        let follower = String::from_utf8_lossy(request.follower_name);
        let observer_key = format!("{follower}:{}", request.target_shard);
        let observer = self.state.borrow_mut().observers.remove(&observer_key);
        let Some(observer) = observer else {
            return Ok(RemoveObserverResponse::default());
        };
        observer.close().await;
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            observer_key,
            term,
            "Removed observer follower"
        );
        Ok(RemoveObserverResponse::default())
    }

    /// Sets the write-freeze of the shard, as Go's `Freeze`. A frozen leader
    /// refuses the new proposals, with [`LeaderError::NotLeader`] so that the
    /// clients route their writes again, without fencing itself: the cursors
    /// of its followers and observers keep streaming its log, while its head
    /// stops advancing. A split freezes its parent so that the children reach
    /// its last entry before it is fenced. A new term clears it.
    ///
    /// It returns the head offset, which while frozen is the last offset that
    /// the children must reach: a freeze returns once the writes accepted
    /// before it are synced.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::Closed`]: the shard is closed.
    /// - [`LeaderError::InvalidTerm`]: the term isn't the shard's.
    /// - [`LeaderError::InvalidStatus`]: the shard doesn't lead.
    /// - Those of the sync of the log.
    pub async fn freeze(
        &self,
        request: &FreezeShardRequestView<'_>,
    ) -> Result<FreezeShardResponse, LeaderError> {
        let _role = self.role.write().await;
        if self.db.borrow().is_none() {
            return Err(LeaderError::Closed);
        }
        {
            let mut state = self.state.borrow_mut();
            if request.term != state.term {
                return Err(LeaderError::InvalidTerm {
                    term: request.term,
                    current: state.term,
                });
            }
            if state.status != ServingStatus::LEADER {
                return Err(LeaderError::InvalidStatus {
                    status: state.status,
                });
            }
            state.frozen = request.frozen;
        }
        // The writes accepted before the freeze are in the log, but the head
        // offset covers them only once they are synced
        if request.frozen {
            self.sync().await?;
        }
        let head_offset = self
            .state
            .borrow()
            .leading
            .as_ref()
            .map_or(INVALID_OFFSET, |leading| leading.tracker.head_offset());
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            frozen = request.frozen,
            term = request.term,
            head_offset,
            "Set shard write-freeze"
        );
        Ok(FreezeShardResponse {
            head_offset,
            ..FreezeShardResponse::default()
        })
    }

    /// The status of the shard, as Go's `GetStatus`, with the statistics of
    /// its database while it has one.
    pub async fn get_status(&self) -> GetStatusResponse {
        let _role = self.role.read().await;
        let db = self.db.borrow().clone();
        let shard_stats = match db {
            Some(db) => Some(db.stats().await),
            None => None,
        };
        let state = self.state.borrow();
        let (head_offset, commit_offset) =
            state
                .leading
                .as_ref()
                .map_or((INVALID_OFFSET, INVALID_OFFSET), |leading| {
                    (
                        leading.tracker.head_offset(),
                        leading.tracker.commit_offset(),
                    )
                });
        GetStatusResponse {
            term: state.term,
            status: state.status.into(),
            head_offset,
            commit_offset,
            shard_stats: shard_stats.into(),
            term_features: TermFeatures {
                features: state.term_options.features.clone(),
                ..TermFeatures::default()
            }
            .into(),
            ..GetStatusResponse::default()
        }
    }

    /// Applies to the database the entries of the log after `commit_offset`,
    /// the last one it applied, as Go's `applyAllEntriesIntoDB`.
    async fn apply_all_entries(&self, commit_offset: i64) -> Result<(), LeaderError> {
        let mut reader = self.wal.reader(commit_offset)?;
        let mut buf = Vec::new();
        let mut callback = WrapperUpdateCallback::default();
        let mut response = WriteResponse::default();
        while reader.has_next() {
            let record = reader.read_next(&mut buf).await?;
            let entry = LogEntryView::decode_view(record.payload)
                .map_err(StateMachineError::InvalidEntry)?;
            response.clear();
            let checksum =
                apply_log_entry(&*self.db()?, &entry, &mut callback, &mut response).await?;
            self.applied_offset.set(entry.offset);
            if let Some(checksum) = checksum {
                self.metrics.record_checksums(checksum, record.payload_crc);
            }
        }
        Ok(())
    }

    async fn log_state(&self) -> Result<(EntryId, i64), LeaderError> {
        get_log_state(&self.wal, &*self.db()?).await
    }

    async fn last_entry_id(&self) -> Result<EntryId, LeaderError> {
        get_last_entry_id_in_wal(&self.wal).await
    }

    /// Closes the shard, as Go's `Close`: it stops leading, then closes the
    /// log, then the database, which it flushes.
    ///
    /// # Errors
    ///
    /// Those of [`Wal::close`] and of [`Db::close`]. The database is closed
    /// even when the log fails to.
    pub async fn close(&self) -> Result<(), LeaderError> {
        let _role = self.role.write().await;
        self.shut_down(false).await
    }

    /// Closes the shard, and removes its log and its database, as Go's
    /// `DeleteShard`.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::Closed`]: the shard is closed.
    /// - [`LeaderError::InvalidTerm`]: the term is before the shard's, which
    ///   closes it.
    /// - Those of [`Wal::delete`] and of [`Db::delete`].
    pub async fn delete_shard(
        &self,
        request: &DeleteShardRequestView<'_>,
    ) -> Result<(), LeaderError> {
        let _role = self.role.write().await;
        if self.db.borrow().is_none() {
            return Err(LeaderError::Closed);
        }
        let term = self.term();
        if request.term < term {
            tracing::warn!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                new_term = request.term,
                "Invalid term when deleting shard"
            );
            let _ = self.shut_down(false).await;
            return Err(LeaderError::InvalidTerm {
                term: request.term,
                current: term,
            });
        }
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term,
            "Deleting shard"
        );
        self.shut_down(true).await
    }

    async fn shut_down(&self, delete: bool) -> Result<(), LeaderError> {
        self.state.borrow_mut().status = ServingStatus::NOT_MEMBER;
        self.stop_leading().await;
        self.reads.close();
        self.reads.wait_idle().await;
        let Some(db) = self.db.borrow_mut().take() else {
            return Ok(());
        };
        let wal = if delete {
            self.wal.delete().await
        } else {
            self.wal.close().await
        };
        // The log's trimming held the database only weakly, and it ended
        // with the log; the applier and the reads ended before
        if let Some(db) = Rc::into_inner(db) {
            if delete {
                db.delete().await?;
            } else {
                db.close().await?;
            }
        }
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            "Closed leader controller"
        );
        Ok(wal?)
    }

    /// Creates a session, as Go's `CreateSession`: its key, which holds its
    /// metadata, is written in the entry whose offset is its id, and it
    /// expires unless it gets a keep-alive within its timeout.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead, or the term
    ///   ended.
    /// - [`LeaderError::Session`] with [`SessionError::InvalidSessionTimeout`]:
    ///   the timeout is out of bounds.
    /// - Those of [`write`](Self::write).
    pub async fn create_session(
        &self,
        request: &CreateSessionRequestView<'_>,
    ) -> Result<CreateSessionResponse, LeaderError> {
        let sessions = self.current_session_manager().await?;
        sessions.create_session(self, request).await
    }

    /// Keeps the session `session_id` alive, as Go's `KeepAlive`.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - [`LeaderError::Session`]: the session isn't live, or the term ended.
    pub async fn keep_alive(&self, session_id: i64) -> Result<(), LeaderError> {
        let sessions = self.current_session_manager().await?;
        Ok(sessions.keep_alive(session_id)?)
    }

    /// Closes a session, as Go's `CloseSession`: its key is deleted, which
    /// deletes its ephemeral records.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead, or the term
    ///   ended.
    /// - [`LeaderError::Session`]: the session isn't live.
    /// - Those of [`write`](Self::write).
    pub async fn close_session(
        &self,
        request: &CloseSessionRequestView<'_>,
    ) -> Result<CloseSessionResponse, LeaderError> {
        let sessions = self.current_session_manager().await?;
        sessions.close_session(self, request).await
    }

    /// The sessions of the term, as Go's `currentSessionManager`. The calls
    /// use them once the gate is released: their writes pass it again, and
    /// fail once a new term stopped them.
    async fn current_session_manager(&self) -> Result<Rc<Sessions>, LeaderError> {
        let _role = self.role.read().await;
        let state = self.state.borrow();
        state
            .leading
            .as_ref()
            .filter(|_| state.status == ServingStatus::LEADER)
            .map(|leading| Rc::clone(&leading.sessions))
            .ok_or(LeaderError::NotLeader)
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
    fn db(&self) -> Result<Rc<Db<F>>, LeaderError> {
        self.db.borrow().clone().ok_or(LeaderError::NotLeader)
    }

    fn ack_offset_gauge(&self, name: &'static str, follower: String) -> SyncGauge {
        let labels = [
            KeyValue::new("shard", self.shard),
            KeyValue::new("follower", follower),
        ];
        new_sync_gauge(name, "", Unit::NONE, &labels)
    }

    fn now_millis(&self) -> u64 {
        let now = self.runtime.system_time().duration_since(UNIX_EPOCH);
        now.map_or(0, |now| now.as_millis() as u64)
    }
}

/// The reads in flight, which the close of the shard waits for, as Go's
/// `waitGroup`.
#[derive(Debug, Default)]
struct Reads {
    count: Cell<usize>,
    idle: Notify,
    closed: Notify,
}

impl Reads {
    fn close(&self) {
        self.closed.notify_waiters();
    }

    /// Runs `read` until the shard closes, as Go's streams end with the
    /// context of the leader: it then fails with [`LeaderError::Closed`].
    async fn until_closed<T>(
        &self,
        read: impl Future<Output = Result<T, LeaderError>>,
    ) -> Result<T, LeaderError> {
        let mut closed = pin!(self.closed.notified());
        closed.as_mut().enable();
        let mut read = pin!(read);
        poll_fn(|cx| match read.as_mut().poll(cx) {
            Poll::Ready(result) => Poll::Ready(result),
            Poll::Pending => closed.as_mut().poll(cx).map(|()| Err(LeaderError::Closed)),
        })
        .await
    }

    async fn wait_idle(&self) {
        loop {
            let idle = pin!(self.idle.notified());
            if self.count.get() == 0 {
                return;
            }
            idle.await;
        }
    }
}

struct ReadGuard<'a>(&'a Reads);

impl Drop for ReadGuard<'_> {
    fn drop(&mut self) {
        let count = self.0.count.get() - 1;
        self.0.count.set(count);
        if count == 0 {
            self.0.idle.notify_waiters();
        }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    fn start_read(&self) -> Result<ReadGuard<'_>, LeaderError> {
        if self.state.borrow().status != ServingStatus::LEADER {
            return Err(LeaderError::NotLeader);
        }
        self.reads.count.set(self.reads.count.get() + 1);
        Ok(ReadGuard(&self.reads))
    }

    /// Reads the records of the gets of `request`, in their order, as Go's
    /// `Read`: each goes to `on_next`, through its index if it names one.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - Those of the database, and those of `on_next`, which end the read.
    pub async fn read(
        &self,
        request: &ReadRequestView<'_>,
        mut on_next: impl AsyncFnMut(&GetResponse) -> Result<(), LeaderError>,
    ) -> Result<(), LeaderError> {
        let _read = self.start_read()?;
        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            term = self.term(),
            "Received read request"
        );
        let mut buf = GetBuf::new();
        let mut index_buf = IndexGetBuf::default();
        let mut response = GetResponse::default();
        for get in request.gets.iter() {
            response = GetResponse::default();
            if get.secondary_index_name.is_some() {
                secondary_index_get(&*self.db()?, get, &mut index_buf, &mut response).await?;
            } else {
                self.db()?.get(get, &mut buf, &mut response).await?;
            }
            on_next(&response).await?;
        }
        drop(response);
        Ok(())
    }

    /// Sends the notification batches of the shard to `on_next`, encoded, as
    /// Go's `GetNotifications`: first an empty batch at the offset that the
    /// subscription starts after, then each batch after it, as the writes
    /// commit them, with its offset. The subscription starts after the
    /// request's offset, or after the batches that the retention deleted
    /// after it, or after the commit offset when the request has none.
    ///
    /// It goes on across the terms, until the shard closes, or `on_next`
    /// fails.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - [`LeaderError::NotificationsNotEnabled`]: the term has no
    ///   notifications.
    /// - [`LeaderError::Closed`]: the shard closed.
    /// - Those of the database, as when a term disables the notifications,
    ///   and those of `on_next`.
    pub async fn get_notifications(
        &self,
        request: &NotificationsRequestView<'_>,
        mut on_next: impl AsyncFnMut(i64, &[u8]) -> Result<(), LeaderError>,
    ) -> Result<(), LeaderError> {
        let (_read, db, offset) = {
            let _role = self.role.read().await;
            let read = self.start_read()?;
            let state = self.state.borrow();
            if !state.term_options.notifications_enabled {
                return Err(LeaderError::NotificationsNotEnabled);
            }
            let db = self.db()?;
            let offset = match request.start_offset_exclusive {
                Some(offset) => {
                    let trimmed = db.trimmed_notifications_offset();
                    if trimmed >= 0 && trimmed > offset {
                        trimmed
                    } else {
                        offset
                    }
                }
                None => state
                    .leading
                    .as_ref()
                    .map_or(INVALID_OFFSET, |leading| leading.tracker.commit_offset()),
            };
            (read, db, offset)
        };
        let dispatch = async {
            tracing::debug!(
                namespace = self.namespace,
                shard = self.shard,
                offset,
                "Sending first dummy notification"
            );
            let confirmation = NotificationBatch {
                shard: self.shard,
                offset,
                ..NotificationBatch::default()
            };
            on_next(offset, &confirmation.encode_to_vec()).await?;
            let mut reader = db.notifications_reader(offset.wrapping_add(1));
            let mut batches = NotificationBatches::default();
            loop {
                reader.wait().await?;
                if !db
                    .read_next_notifications(&mut reader, &mut batches)
                    .await?
                {
                    continue;
                }
                tracing::debug!(
                    namespace = self.namespace,
                    shard = self.shard,
                    term = self.term(),
                    list_size = batches.len(),
                    "Got a new list of notification batches"
                );
                for (offset, batch) in batches.iter() {
                    on_next(offset, batch).await?;
                }
            }
        };
        self.reads.until_closed(dispatch).await
    }

    /// Runs `call` until the shard closes, as Go's calls that monitor the
    /// context of the leader.
    ///
    /// # Errors
    ///
    /// [`LeaderError::Closed`]: the shard closed first.
    pub async fn until_closed<T>(&self, call: impl Future<Output = T>) -> Result<T, LeaderError> {
        self.reads.until_closed(async { Ok(call.await) }).await
    }

    /// A waiter of the last key of the sequence of `request`, as Go's
    /// `GetSequenceUpdates`: it gets the last key that the database holds, if
    /// any, then the key of every write that commits one, until the shard
    /// closes.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - Those of the read of the last key.
    pub async fn get_sequence_updates(
        &self,
        request: &GetSequenceUpdatesRequestView<'_>,
    ) -> Result<SequenceWaiter, LeaderError> {
        let _role = self.role.read().await;
        let term = {
            let state = self.state.borrow();
            if state.status != ServingStatus::LEADER {
                return Err(LeaderError::NotLeader);
            }
            state.term
        };
        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            term,
            key = %request.key.escape_ascii(),
            "Received get sequence updates request"
        );
        Ok(self
            .db()?
            .get_sequence_updates(request.key.as_ref())
            .await?)
    }

    /// Lists the keys of `request`, in their order, as Go's `List`: each goes
    /// to `on_next`, through its index if it names one.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - Those of the database, and those of `on_next`, which end the list.
    pub async fn list(
        &self,
        request: &ListRequestView<'_>,
        mut on_next: impl AsyncFnMut(&[u8]) -> Result<(), LeaderError>,
    ) -> Result<(), LeaderError> {
        let _read = self.start_read()?;
        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            term = self.term(),
            start_inclusive = %request.start_inclusive.escape_ascii(),
            end_exclusive = %request.end_exclusive.escape_ascii(),
            "Received list request"
        );
        if request.secondary_index_name.is_some() {
            let mut it = secondary_index_list(&*self.db()?, request).await?;
            while it.is_valid() {
                on_next(it.key()).await?;
                it.next().await?;
            }
        } else {
            let mut it = self.db()?.list(request).await?;
            while it.is_valid() {
                on_next(it.key()).await?;
                it.next().await?;
            }
        }
        Ok(())
    }

    /// Scans the records of `request`, in their order, as Go's `RangeScan`:
    /// each goes to `on_next`, through its index if it names one.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - Those of the database, and those of `on_next`, which end the scan.
    pub async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
        mut on_next: impl AsyncFnMut(&GetResponse) -> Result<(), LeaderError>,
    ) -> Result<(), LeaderError> {
        let _read = self.start_read()?;
        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            term = self.term(),
            start_inclusive = %request.start_inclusive.escape_ascii(),
            end_exclusive = %request.end_exclusive.escape_ascii(),
            "Received range-scan request"
        );
        if request.secondary_index_name.is_some() {
            let mut it = secondary_index_range_scan(&*self.db()?, request).await?;
            while it.is_valid() {
                on_next(it.record()).await?;
                it.next().await?;
            }
        } else {
            let mut it = self.db()?.range_scan(request).await?;
            let mut response = GetResponse::default();
            while it.is_valid() {
                response = GetResponse::default();
                it.record(&mut response)?;
                on_next(&response).await?;
                it.next().await?;
            }
            drop(response);
        }
        Ok(())
    }
}

type Answer = oneshot::Sender<Result<WriteResponse, LeaderError>>;

#[derive(Debug)]
struct Proposal {
    entry: LogEntry,
    /// The CRC of the record of the entry in the log.
    crc: u32,
    /// When the entry was proposed, which its write latency runs from.
    proposed_at: Instant,
    answer: Option<Answer>,
}

#[derive(Debug, Default)]
struct Proposals {
    queue: RefCell<VecDeque<Proposal>>,
    waker: RefCell<Option<Waker>>,
    closed: Cell<bool>,
}

impl Proposals {
    fn push(&self, proposal: Proposal) {
        self.queue.borrow_mut().push_back(proposal);
        self.wake();
    }

    fn close(&self) {
        self.closed.set(true);
        self.wake();
    }

    fn wake(&self) {
        if let Some(waker) = self.waker.borrow_mut().take() {
            waker.wake();
        }
    }

    async fn closed(&self) {
        poll_fn(|cx| {
            if self.closed.get() {
                return Poll::Ready(());
            }
            *self.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }

    async fn next(&self) -> Option<Proposal> {
        poll_fn(|cx| {
            if let Some(proposal) = self.queue.borrow_mut().pop_front() {
                return Poll::Ready(Some(proposal));
            }
            if self.closed.get() {
                return Poll::Ready(None);
            }
            *self.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }
}

struct Applying<F: Fs> {
    namespace: String,
    shard: i64,
    term: i64,
    runtime: Runtime,
    wal: Rc<Wal<F>>,
    db: Rc<Db<F>>,
    proposals: Rc<Proposals>,
    waiter: ProgressWaiter,
    applied_offset: Rc<Cell<i64>>,
    metrics: Rc<Metrics>,
}

/// Applies the committed entries of the term, one at a time and in the order
/// of their offsets, as Go's `applyCommitted`. A failure that doesn't reject
/// the request, like a storage error, is retried until the entry is applied:
/// moving on would apply the next entries without it. Once the term ends, the
/// entries left fail, and the next leader applies them from the log.
async fn apply_committed<F: Fs>(mut applying: Applying<F>) {
    let mut callback = WrapperUpdateCallback::default();
    let mut ended = false;
    while let Some(proposal) = applying.proposals.next().await {
        let offset = proposal.entry.offset;
        let result = if ended
            || applying
                .waiter
                .wait_for_commit_offset(offset)
                .await
                .is_err()
        {
            ended = true;
            Err(LeaderError::NotApplied { offset })
        } else {
            let mut result = apply(&applying.db, &proposal.entry, &mut callback).await;
            if !is_applied(&result) {
                result = applying.retry_apply(offset, result, &mut callback).await;
            }
            if is_applied(&result) {
                applying.applied_offset.set(offset);
                if let Ok(ApplyResponse {
                    checksum: Some(checksum),
                    ..
                }) = result
                {
                    applying.metrics.record_checksums(checksum, proposal.crc);
                }
            } else {
                ended = true;
            }
            result.map(|response| response.write_response)
        };
        if ended {
            applying.proposals.close();
        }
        let latency = applying.runtime.now() - proposal.proposed_at;
        applying.metrics.write_latency.record(latency);
        if let Some(answer) = proposal.answer {
            let _ = answer.send(result);
        }
    }
}

/// Whether the apply of an entry that returned `result` is complete, as Go's
/// `isApplied`: a rejected request has no effect, but its entry is applied.
fn is_applied(result: &Result<ApplyResponse, LeaderError>) -> bool {
    matches!(
        result,
        Ok(_) | Err(LeaderError::Db(DbError::WriteRejected(_)))
    )
}

impl<F: Fs> Applying<F> {
    /// Applies again the entry at `offset`, which failed to apply with
    /// `result`, until it's applied or rejected, or the term ends, as Go's
    /// `retryApply`.
    async fn retry_apply(
        &self,
        offset: i64,
        mut result: Result<ApplyResponse, LeaderError>,
        callback: &mut WrapperUpdateCallback,
    ) -> Result<ApplyResponse, LeaderError> {
        let mut backoff = new_back_off(&self.runtime);
        while let Err(error) = &result
            && !is_applied(&result)
        {
            if self.proposals.closed.get() {
                return Err(LeaderError::NotApplied { offset });
            }
            let retry_after = backoff.next().unwrap_or_default();
            tracing::error!(
                namespace = self.namespace,
                shard = self.shard,
                term = self.term,
                offset,
                %error,
                ?retry_after,
                "Failed to apply a committed entry, retrying"
            );
            let mut sleep = pin!(self.runtime.sleep(retry_after));
            let mut closed = pin!(self.proposals.closed());
            let slept = poll_fn(|cx| {
                if sleep.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(true);
                }
                closed.as_mut().poll(cx).map(|()| false)
            })
            .await;
            if slept {
                // The failed apply can have modified the request, like the key
                // of a sequential put: apply the entry as it was appended to
                // the log
                result = self.apply_from_wal(offset, callback).await;
            }
        }
        result
    }

    /// Applies the entry at `offset`, as the log has it, as Go's
    /// `applyFromWal`.
    async fn apply_from_wal(
        &self,
        offset: i64,
        callback: &mut WrapperUpdateCallback,
    ) -> Result<ApplyResponse, LeaderError> {
        let mut reader = self.wal.reader(offset - 1)?;
        let mut buf = Vec::new();
        let record = reader.read_next(&mut buf).await?;
        let entry =
            LogEntry::decode(&mut &record.payload[..]).map_err(StateMachineError::InvalidEntry)?;
        apply(&self.db, &entry, callback).await
    }
}

/// Applies `entry` as the proposal that it holds: a rejected write is a
/// database error, as the clients get it.
async fn apply<F: Fs>(
    db: &Db<F>,
    entry: &LogEntry,
    callback: &mut WrapperUpdateCallback,
) -> Result<ApplyResponse, LeaderError> {
    let proposal = LogProposal::from_log_entry(entry)?;
    Ok(proposal.apply(db, callback).await?)
}

/// The id of the last entry that the log synced, or the invalid one if it holds
/// none, as Go's `getLastEntryIdInWal`.
async fn get_last_entry_id_in_wal<F, E>(wal: &Wal<F>) -> Result<EntryId, E>
where
    F: Fs,
    E: From<WalError> + From<StateMachineError>,
{
    let mut reader = wal.reverse_reader();
    if !reader.has_next() {
        return Ok(EntryId {
            term: INVALID_TERM,
            offset: INVALID_OFFSET,
            ..EntryId::default()
        });
    }
    let mut buf = Vec::new();
    let record = reader.read_next(&mut buf).await?;
    let entry =
        LogEntryView::decode_view(record.payload).map_err(StateMachineError::InvalidEntry)?;
    Ok(EntryId {
        term: entry.term,
        offset: entry.offset,
        ..EntryId::default()
    })
}

/// The head of the log, and the commit offset of the database, as Go's
/// `GetLogState`: with an empty log, the head is at the commit offset, of no
/// term. A follower reports them for its election too.
pub(crate) async fn get_log_state<F, E>(wal: &Wal<F>, db: &Db<F>) -> Result<(EntryId, i64), E>
where
    F: Fs,
    E: From<WalError> + From<DbError> + From<StateMachineError>,
{
    let commit_offset = db.read_commit_offset().await?;
    let mut head = get_last_entry_id_in_wal::<F, E>(wal).await?;
    if head.offset == INVALID_OFFSET && commit_offset != INVALID_OFFSET {
        head = EntryId {
            term: INVALID_TERM,
            offset: commit_offset,
            ..EntryId::default()
        };
    }
    Ok((head, commit_offset))
}

/// The id of the last entry of `wal` of `term` or an earlier one, or the
/// invalid one if it has none, as Go's `getHighestEntryOfTerm`.
async fn get_highest_entry_of_term<F: Fs>(wal: &Wal<F>, term: i64) -> Result<EntryId, LeaderError> {
    let mut reader = wal.reverse_reader();
    let mut buf = Vec::new();
    while reader.has_next() {
        let record = reader.read_next(&mut buf).await?;
        let entry =
            LogEntryView::decode_view(record.payload).map_err(StateMachineError::InvalidEntry)?;
        if entry.term <= term {
            return Ok(EntryId {
                term: entry.term,
                offset: entry.offset,
                ..EntryId::default()
            });
        }
    }
    Ok(invalid_entry_id())
}

/// The id of no entry, as Go's `InvalidEntryId`.
fn invalid_entry_id() -> EntryId {
    EntryId {
        term: INVALID_TERM,
        offset: INVALID_OFFSET,
        ..EntryId::default()
    }
}

fn entry_id(view: &EntryIdView<'_>) -> EntryId {
    EntryId {
        term: view.term,
        offset: view.offset,
        ..EntryId::default()
    }
}

fn entry_id_of(view: Option<&EntryIdView<'_>>) -> EntryId {
    view.map(entry_id).unwrap_or_default()
}

fn write_entry_value(request: WriteRequest) -> Vec<u8> {
    LogEntryValue {
        value: WriteRequests {
            writes: vec![request],
            ..WriteRequests::default()
        }
        .into(),
        ..LogEntryValue::default()
    }
    .encode_to_vec()
}

/// What the log asks of its shard: the offset of the last entry applied to
/// the database, which its recovery and its trimming keep the entries after,
/// and the flush of the database, before the trimming removes them.
#[derive(Debug)]
struct DbProvider<F: Fs> {
    db: Weak<Db<F>>,
    applied_offset: Rc<Cell<i64>>,
}

impl<F: Fs> CommitOffsetProvider for DbProvider<F> {
    fn commit_offset(&self) -> i64 {
        self.applied_offset.get()
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        match self.db.upgrade() {
            Some(db) => Ok(db.flush().await?),
            // The shard closed it, after the log
            None => Ok(()),
        }
    }
}

/// Why the leader of a shard fails a call.
#[derive(Debug, thiserror::Error)]
pub enum LeaderError {
    /// The term is not the shard's, or before it, as Go's `ErrInvalidTerm`.
    #[error("{}", ProtocolError::InvalidTerm)]
    InvalidTerm {
        /// The term of the call.
        term: i64,
        /// The term of the shard.
        current: i64,
    },
    /// The shard isn't in the status the call needs, as Go's
    /// `ErrInvalidStatus`.
    #[error("{}", ProtocolError::InvalidStatus)]
    InvalidStatus {
        /// The status of the shard.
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
    /// The database enabled features that the ensemble of the term doesn't
    /// all support, as Go's wrapped `ErrUnsupportedFeatures`: a member without
    /// them would apply the entries differently.
    #[error(
        "cannot lead term {term}: features {features:?} are enabled in the database but not \
         supported by the whole ensemble: {}",
        ProtocolError::UnsupportedFeatures
    )]
    MissingFeatures {
        /// The term.
        term: i64,
        /// The features.
        features: Vec<EnumValue<Feature>>,
    },
    /// The shard doesn't lead, as Go's `ErrNodeIsNotLeader`.
    #[error("{}", ProtocolError::NodeIsNotLeader)]
    NotLeader,
    /// An entry larger than a segment of the log, as Go's wrapped
    /// `ErrWALEntryTooLarge`.
    #[error("{size} bytes, larger than {max}: invalid argument: entry too large")]
    EntryTooLarge {
        /// The size of the entry, encoded.
        size: usize,
        /// The size of the largest entry.
        max: usize,
    },
    /// The entry was appended, but not applied by this term: it ended, or an
    /// entry before it failed to apply. As Go's wrapped
    /// `ErrResourceUnavailable`.
    #[error(
        "oxia: the term ended before applying the entry {offset}: {}",
        ProtocolError::ResourceUnavailable
    )]
    NotApplied {
        /// The offset of the entry.
        offset: i64,
    },
    /// A follower committed entries that the leader doesn't have, as Go's
    /// wrapped `ErrResourceConflict`: it must not lead, or they'd get lost.
    #[error(
        "the follower has committed entries the leader doesn't have. follower-commit-offset: \
         {follower_commit_offset} - leader-head-offset: {leader_head_offset}: {}",
        ProtocolError::ResourceConflict
    )]
    FollowerAhead {
        /// The commit offset of the follower.
        follower_commit_offset: i64,
        /// The head offset of the leader.
        leader_head_offset: i64,
    },
    /// A follower doesn't support the features that the shard requires, as
    /// Go's wrapped `ErrUnsupportedFeatures`.
    #[error(
        "follower {follower} does not support features {features:?} required by the shard: {}",
        ProtocolError::UnsupportedFeatures
    )]
    FollowerMissingFeatures {
        /// The follower.
        follower: String,
        /// The features.
        features: Vec<EnumValue<Feature>>,
    },
    /// The replication factor has no room for another follower.
    #[error("all followers are already attached")]
    AllFollowersAttached,
    /// A split of a shard that still holds records of its own split outside
    /// its hash range, as Go's `errSplitFilterPending`: the children would
    /// apply the steps of its deferred filter with their own filter, and keep
    /// other records than the shard. The split can start once the filter
    /// completed.
    #[error(
        "the shard still holds records outside its hash range since its split: {}",
        ProtocolError::ResourceUnavailable
    )]
    SplitFilterPending,
    /// A call to a follower failed.
    #[error("{0}")]
    Rpc(#[from] Status),
    /// The log failed.
    #[error("{0}")]
    Wal(#[from] WalError),
    /// The database failed.
    #[error("{0}")]
    Db(#[from] DbError),
    /// An entry of the log doesn't apply.
    #[error("{0}")]
    Apply(#[from] StateMachineError),
    /// The tracker of the offsets closed before the entries were committed.
    #[error("{0}")]
    Tracker(#[from] QuorumAckError),
    /// The shard is closed, as Go's `ErrResourceUnavailable`.
    #[error("{}", ProtocolError::ResourceUnavailable)]
    Closed,
    /// The term has no notifications, as Go's `ErrNotificationsNotEnabled`.
    #[error("{}", ProtocolError::NotificationsNotEnabled)]
    NotificationsNotEnabled,
    /// A call to the sessions failed.
    #[error("{0}")]
    Session(#[from] SessionError),
    /// The database of the shard was replaced since a checkpoint, as Go's
    /// wrapped `ErrUnavailable`.
    #[error("the database of the shard was replaced: unavailable")]
    DatabaseReplaced,
    /// The client of the call is gone, as Go's `context.Canceled`.
    #[error("context canceled")]
    Cancelled,
}

/// The status of the error, as Go's `IntoGrpcStatusError` gives it: the code
/// and the reason of its protocol error, or `Unknown` with its text.
impl From<LeaderError> for Status {
    fn from(error: LeaderError) -> Self {
        let message = error.to_string();
        let protocol = match error {
            LeaderError::InvalidTerm { .. } => ProtocolError::InvalidTerm,
            LeaderError::InvalidStatus { .. } => ProtocolError::InvalidStatus,
            LeaderError::UnsupportedFeatures { .. }
            | LeaderError::MissingFeatures { .. }
            | LeaderError::FollowerMissingFeatures { .. } => ProtocolError::UnsupportedFeatures,
            LeaderError::NotLeader => ProtocolError::NodeIsNotLeader,
            LeaderError::NotApplied { .. }
            | LeaderError::Closed
            | LeaderError::SplitFilterPending
            | LeaderError::Db(DbError::NotificationsTrimmed { .. }) => {
                ProtocolError::ResourceUnavailable
            }
            LeaderError::NotificationsNotEnabled => ProtocolError::NotificationsNotEnabled,
            LeaderError::Session(error) => return error.into(),
            LeaderError::FollowerAhead { .. } => ProtocolError::ResourceConflict,
            LeaderError::Rpc(status) => return status,
            LeaderError::Cancelled => return Status::new(Code::Canceled, message),
            LeaderError::EntryTooLarge { .. }
            | LeaderError::AllFollowersAttached
            | LeaderError::Wal(_)
            | LeaderError::Db(_)
            | LeaderError::Apply(_)
            | LeaderError::Tracker(_)
            | LeaderError::DatabaseReplaced => return Status::new(Code::Unknown, message),
        };
        protocol.status(message, None)
    }
}

#[cfg(test)]
pub(crate) mod tests;
