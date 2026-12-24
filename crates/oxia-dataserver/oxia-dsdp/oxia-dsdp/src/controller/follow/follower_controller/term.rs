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
use oxia_db::feature;
use oxia_proto::io::oxia::proto::v1::HashRange;
use oxia_proto::replication::{EntryId, TruncateRequestView, TruncateResponse};
use roble::Fs;

use super::database::{close_db, init_database};
use super::follower_controller::FollowerController;
use crate::controller::lead::leader_controller::log_state;
use crate::controller::term::{FencedHead, Role, TermConfig};
use crate::error::{FollowerError, WalError, unavailable};
use crate::wal::INVALID_OFFSET;
use oxia_db::{INVALID_TERM, TermOptions};

impl<F: Fs + 'static> FollowerController<F> {
    /// Fences the follower in `new_term`, as Go's `NewTerm`: it ends the
    /// replication stream, records the term, with the options of `config`, if
    /// the call has one, and returns the head of its log and its commit
    /// offset, for the election.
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
        new_term: i64,
        config: Option<&TermConfig>,
    ) -> Result<FencedHead, FollowerError> {
        if self.closed.get() {
            return Err(FollowerError::Closed);
        }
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
            config
                .into_iter()
                .flat_map(|config| config.features.iter().copied()),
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
        let key_sorting = config.and_then(|config| config.key_sorting);
        let encoder = self.db()?.encoder();
        if key_sorting.is_some_and(|wanted| wanted != encoder) {
            self.convert_database(config)
                .await
                .map_err(|e| unavailable("database conversion failed", e))?;
        }

        let db = self.db()?;
        let db_option = TermOptions::of_new_term(config);
        db.enable_notifications(db_option.notifications_enabled);
        db.update_term(new_term, &db_option, self.now_millis())
            .await
            .map_err(|e| unavailable("persistent term failed", e))?;
        self.term.set(new_term);
        self.role.set(Role::Fenced);

        // Closing the replication stream waited for the entries it appended to
        // be durable: the head covers them
        self.state_applier_cond.notify_one();
        let (head_entry_id, db_commit_offset) =
            match log_state::<F, FollowerError>(self.wal.get().as_ref(), &db).await {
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
        Ok(FencedHead {
            head_entry_id,
            features_enabled: db.features().iter().map(EnumValue::from).collect(),
            commit_offset,
        })
    }

    /// Opens the database again with the key sorting of a new term, which
    /// converts it. If it can't, it opens the database as it is, for the next
    /// new term to convert. Must be called while holding the lock.
    async fn convert_database(&self, config: Option<&TermConfig>) -> Result<(), FollowerError> {
        // The follower keeps its commit offset: flush the entries it applied,
        // which a close that fails could lose
        self.db()?.flush().await?;
        // The store is closed even when its close reports an error, so a
        // failed close is recovered by opening it again as well
        let old_db = self.db.borrow_mut().take();
        let converted = async {
            close_db(old_db).await?;
            let (_, _, db) =
                init_database(&self.kv_factory, &self.namespace, self.shard, config).await?;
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
        if self.role.get() != Role::Fenced {
            return Err(FollowerError::InvalidStatus {
                role: self.role.get(),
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
        self.role.set(Role::Follower);
        let head_offset = self.truncate_wal(head_offset).await.map_err(|e| {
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

impl<F: Fs + 'static> FollowerController<F> {
    /// Drops the entries of the log after `head_offset`, and returns the
    /// offset of its last entry, or [`INVALID_OFFSET`] once it holds none, as
    /// Go's `TruncateLog`.
    ///
    /// A truncation that would drop an entry that a quorum committed fails
    /// with [`fanwal::Error::BelowCommit`]: the leader of the term chose a head
    /// before the commit offset that it advertised, a bug, which it logs.
    async fn truncate_wal(&self, head_offset: i64) -> Result<i64, WalError> {
        let Some(wal) = self.wal.get().filter(|wal| !wal.is_empty()) else {
            return Ok(INVALID_OFFSET);
        };
        if let Err(error) = wal.truncate_after(head_offset).await {
            if let WalError::Log(fanwal::Error::BelowCommit { commit }) = &error {
                tracing::error!(
                    namespace = self.namespace,
                    shard = self.shard,
                    head_offset,
                    commit,
                    "Bug: the leader truncates entries that a quorum committed"
                );
            }
            return Err(error);
        }
        Ok(wal.last_offset())
    }
}
