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

//! The changes of term and of role: fencing, leading and stopping.

use std::future::poll_fn;
use std::pin::pin;
use std::rc::{Rc, Weak};
use std::task::Poll;

use buffa::{EnumValue, Message};
use oxia_common::feature;
use oxia_common::metric::{Unit, labels_for_shard, new_sync_gauge};
use oxia_proto::io::oxia::proto::v1::{DeleteRequest, WriteRequest};
use oxia_proto::proto::{ControlRequest, FeatureEnableRequest, LogEntryValue};
use oxia_proto::replication::{
    BecomeLeaderRequestView, LogEntry, NewTermRequestView, NewTermResponse, ServingStatus,
};
use roble::Fs;

use super::apply::{Applying, Proposals, apply_committed};
use super::error::LeaderError;
use super::leader_controller::{
    LeaderController, Leading, NO_OP_VALUE, ORPHANED_EPHEMERALS_BATCH_SIZE,
};
use super::log::{entry_id, write_entry_value};
use super::write::sync_proposals;
use crate::controller::lead::quorum_ack_tracker::QuorumAckTracker;
use crate::controller::lead::session_manager::{Sessions, read_sessions};
use crate::db::TermOptions;
use crate::rpc::rpc_provider::ReplicationRpc;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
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

        let missing = feature::missing(
            self.db()?.features().iter().map(EnumValue::from),
            &request.features_supported,
        );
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
        let syncer = self.runtime.spawn(sync_proposals(
            Rc::clone(&self.wal),
            Rc::clone(&tracker),
            Rc::clone(&proposals),
        ));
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
                syncer,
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
            let offset = self.propose(|_| value, None).await?;
            self.sync_to(offset).await?;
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

    /// Stops leading the term: the entries not applied yet fail, and are left
    /// to the next leader, and the cursors of the followers close.
    pub(super) async fn stop_leading(&self) {
        let leading = self.state.borrow_mut().leading.take();
        if let Some(leading) = leading {
            // The expiry task can be waiting for the gate, to delete the
            // sessions: it ends on its own once it sees them stopped
            leading.sessions.stop();
            leading.expiry.detach();
            leading.proposals.close();
            leading.tracker.close();
            leading.syncer.await;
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
}
