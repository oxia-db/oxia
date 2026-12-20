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

use std::rc::Rc;

use buffa::EnumValue;
use oxia_common::feature;
use oxia_proto::io::oxia::proto::v1::HashRange;
use oxia_proto::replication::{
    EntryId, NewTermOptionsView, NewTermRequestView, NewTermResponse, ServingStatus,
    TruncateRequestView, TruncateResponse,
};
use roble::Fs;

use super::database::{close_db, encoder_of, init_database};
use super::error::{FollowerError, unavailable};
use super::follower_controller::FollowerController;
use crate::controller::lead::leader_controller::log_state;
use crate::db::{INVALID_TERM, TermOptions};

impl<F: Fs + 'static> FollowerController<F> {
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
            match log_state::<F, FollowerError>(&self.wal, &db).await {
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
}
