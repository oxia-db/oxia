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

//! The leader of a shard, as `leader_controller.go` is in Go: here only its
//! life, from opening the shard to leading it with no followers, and closing
//! it.

use std::cell::{Cell, RefCell};
use std::rc::{Rc, Weak};
use std::time::UNIX_EPOCH;

use buffa::{EnumValue, Message, MessageView};
use oxia_common::compare::Encoder;
use oxia_common::constant::ProtocolError;
use oxia_common::feature;
use oxia_proto::io::oxia::proto::v1::WriteResponse;
use oxia_proto::replication::{
    BecomeLeaderRequestView, EntryId, Feature, LogEntry, LogEntryView, NewTermRequestView,
    NewTermResponse, ServingStatus,
};
use oxia_runtime::Runtime;
use roble::Fs;
use tokio::sync::RwLock;

use super::WrapperUpdateCallback;
use super::quorum_ack_tracker::{QuorumAckError, QuorumAckTracker};
use crate::controller::statemachine::{StateMachineError, apply_log_entry};
use crate::db::{Db, DbError, INVALID_TERM, TermOptions, kvstore};
use crate::wal::{self, CommitOffsetProvider, INVALID_OFFSET, Wal, WalError};

/// The value of a log entry with no operation: a write request without any,
/// which only advances the commit offset, as Go's `NoOpValue`. A leader appends
/// one for its term, to commit the entries of the earlier terms.
const NO_OP_VALUE: &[u8] = &[0x0a, 0x02, 0x0a, 0x00];

/// The leader of a shard, as Go's `leaderController`: it opens the shard's
/// database and log, takes the terms that the coordinator gives it, and leads
/// the shard once it is told to.
///
/// It owns the database and the log. A change of term or of role closes its
/// gate, `role`, which the requests will pass, and waits for the ones already
/// past it: it is the only thing in a shard that plays the part of a lock
/// (`docs/rust/2-architecture.md` §3.2).
///
/// Not ported yet: the followers and the observers, the writes and the reads,
/// the sessions, the features that a new leader enables, the notifications,
/// the freeze and the splits, the checkpoints, the status and the deletion of
/// the shard, and the metrics.
#[derive(Debug)]
pub struct LeaderController<F: Fs> {
    namespace: String,
    shard: i64,
    runtime: Runtime,
    db: Rc<Db<F>>,
    wal: Rc<Wal<F>>,
    /// The offset of the last entry applied to the database, which the trimming
    /// of the log keeps the entries after.
    applied_offset: Rc<Cell<i64>>,
    /// The gate of the changes of term and of role.
    role: RwLock<()>,
    /// What the changes of term and of role change. No borrow of it is held
    /// across a wait.
    state: RefCell<State>,
}

#[derive(Debug)]
struct State {
    status: ServingStatus,
    term: i64,
    term_options: TermOptions,
    replication_factor: u32,
    /// The offsets of the log, while the shard leads its term.
    tracker: Option<QuorumAckTracker>,
}

impl<F: Fs + 'static> LeaderController<F> {
    /// Opens the leader of `shard` of `namespace`, as Go's
    /// `NewLeaderController`: its database, with the key sorting
    /// `key_sorting`, or its own when that is `None`, then its log, whose
    /// recovery discards only the entries past the commit offset of the
    /// database. It serves no term until it is given one.
    ///
    /// # Errors
    ///
    /// - Those of [`Db::open`], of [`Db::read_term`], and of the reads of the
    ///   database's commit offset.
    /// - Those of [`wal::Factory::new_wal`].
    pub async fn open(
        kv_factory: &kvstore::Factory<F>,
        wal_factory: &wal::Factory<F>,
        runtime: Runtime,
        namespace: &str,
        shard: i64,
        key_sorting: Option<Encoder>,
    ) -> Result<Self, LeaderError> {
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
        Ok(LeaderController {
            namespace: namespace.to_owned(),
            shard,
            runtime,
            db,
            wal,
            applied_offset,
            role: RwLock::new(()),
            state: RefCell::new(State {
                status,
                term,
                term_options,
                replication_factor: 0,
                tracker: None,
            }),
        })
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
        self.db
            .update_term(term, &term_options, self.now_millis())
            .await?;
        self.db
            .enable_notifications(term_options.notifications_enabled);
        {
            let mut state = self.state.borrow_mut();
            state.term = term;
            state.term_options = term_options;
            state.status = ServingStatus::FENCED;
            state.replication_factor = 0;
            state.tracker = None;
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
            features_enabled: self.db.features().iter().map(EnumValue::from).collect(),
            commit_offset: Some(commit_offset),
            ..NewTermResponse::default()
        })
    }

    /// Leads the shard in its term, as Go's `BecomeLeader`: it commits the
    /// entries of its log, with an entry of its term if some aren't yet,
    /// applies to the database the ones it doesn't hold, and serves the shard
    /// from then on.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::InvalidStatus`]: the shard isn't fenced.
    /// - [`LeaderError::InvalidTerm`]: the term isn't the shard's.
    /// - [`LeaderError::Replication`]: the request has followers, or a
    ///   replication factor above one.
    /// - [`LeaderError::MissingFeatures`]: the database enabled features that
    ///   the ensemble doesn't support.
    /// - Those of the database and of the log, and of the entries that don't
    ///   apply.
    ///
    /// The shard stays fenced on a failure.
    pub async fn become_leader(
        &self,
        request: &BecomeLeaderRequestView<'_>,
    ) -> Result<(), LeaderError> {
        let _role = self.role.write().await;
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
        let result = self.lead(request).await;
        let mut state = self.state.borrow_mut();
        match result {
            Ok(()) => {
                state.status = ServingStatus::LEADER;
                tracing::info!(
                    namespace = self.namespace,
                    shard = self.shard,
                    term = state.term,
                    "Started leading the shard"
                );
            }
            Err(_) => {
                state.replication_factor = 0;
                state.tracker = None;
            }
        }
        result
    }

    async fn lead(&self, request: &BecomeLeaderRequestView<'_>) -> Result<(), LeaderError> {
        if request.replication_factor > 1 || !request.follower_maps.is_empty() {
            return Err(LeaderError::Replication {
                replication_factor: request.replication_factor,
            });
        }
        let term = request.term;
        let head = self.last_entry_id().await?;
        let db_commit_offset = self.db.read_commit_offset().await?;
        // A leader seeded from a snapshot has an empty log while its database
        // holds the entries up to the snapshot: its entries continue after them
        let head_offset = head.offset.max(db_commit_offset);
        let tracker =
            QuorumAckTracker::new(request.replication_factor, head_offset, db_commit_offset);
        let mut waiter = tracker.waiter();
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
        {
            let mut state = self.state.borrow_mut();
            state.replication_factor = request.replication_factor;
            state.tracker = Some(tracker);
        }
        waiter.wait_for_commit_offset(commit_offset).await?;
        self.apply_all_entries(db_commit_offset).await?;

        let enabled = self.db.features().iter().map(EnumValue::from);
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
        Ok(())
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
            apply_log_entry(&self.db, &entry, &mut callback, &mut response).await?;
            self.applied_offset.set(entry.offset);
        }
        Ok(())
    }

    /// The head of the log, and the commit offset of the database, as Go's
    /// `GetLogState`: with an empty log, the head is at the commit offset, of
    /// no term.
    async fn log_state(&self) -> Result<(EntryId, i64), LeaderError> {
        let commit_offset = self.db.read_commit_offset().await?;
        let mut head = self.last_entry_id().await?;
        if head.offset == INVALID_OFFSET && commit_offset != INVALID_OFFSET {
            head = EntryId {
                term: INVALID_TERM,
                offset: commit_offset,
                ..EntryId::default()
            };
        }
        Ok((head, commit_offset))
    }

    /// The id of the last entry that the log synced, or the invalid one if it
    /// holds none, as Go's `getLastEntryIdInWal`.
    async fn last_entry_id(&self) -> Result<EntryId, LeaderError> {
        let mut reader = self.wal.reverse_reader();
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

    /// Closes the shard, as Go's `Close`: it stops leading, then closes the
    /// log, then the database, which it flushes.
    ///
    /// # Errors
    ///
    /// Those of [`Wal::close`] and of [`Db::close`]. The database is closed
    /// even when the log fails to.
    pub async fn close(self) -> Result<(), LeaderError> {
        let _role = self.role.write().await;
        self.state.borrow_mut().tracker = None;
        let closed = self.wal.close().await;
        drop(self.wal);
        // The log's trimming held the database only weakly, and it ended
        // with the log
        if let Some(db) = Rc::into_inner(self.db) {
            db.close().await?;
        }
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            "Closed leader controller"
        );
        Ok(closed?)
    }

    fn now_millis(&self) -> u64 {
        let now = self.runtime.system_time().duration_since(UNIX_EPOCH);
        now.map_or(0, |now| now.as_millis() as u64)
    }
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
    /// A term with followers, which are not ported yet.
    #[error(
        "the replication to followers is not supported yet: replication factor {replication_factor}"
    )]
    Replication {
        /// The replication factor of the term.
        replication_factor: u32,
    },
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
}

#[cfg(test)]
mod tests;
