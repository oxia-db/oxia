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

use crate::controller::term::Role;
use roble::Fs;

use super::database::FollowerFlush;
use super::follower_controller::FollowerController;
use crate::controller::follow::log_synchronizer::{LogSynchronizer, LogSynchronizerParams};
use crate::error::FollowerError;
use oxia_db::INVALID_TERM;
use oxia_dsapi::stream::{Replies, Requests};

impl<F: Fs + 'static> FollowerController<F> {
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
    pub async fn append_entries(
        &self,
        requests: Requests,
        replies: Replies,
        term: i64,
    ) -> Result<(), FollowerError> {
        let synchronizer = self.new_log_synchronizer(requests, replies, term).await?;
        synchronizer.sync_and_close().await
    }

    async fn new_log_synchronizer(
        &self,
        requests: Requests,
        replies: Replies,
        term: i64,
    ) -> Result<Rc<LogSynchronizer<FollowerFlush<F>>>, FollowerError> {
        if self.closed.get() {
            return Err(FollowerError::Closed);
        }
        let _lock = self.rw_mutex.write().await;
        if self.closed.get() {
            return Err(FollowerError::Closed);
        }
        if self.role.get() == Role::NotMember {
            return Err(FollowerError::NotMember);
        }
        if term != INVALID_TERM && term != self.term.get() {
            let current = self.term.get();
            return Err(FollowerError::InvalidTerm { term, current });
        }
        let old = self.log_synchronizer.borrow().clone();
        if let Some(old) = old.filter(|old| old.is_valid()) {
            if term == INVALID_TERM {
                return Err(FollowerError::Replicating);
            }
            tracing::warn!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                "Replacing the replication stream of the leader"
            );
            old.close().await;
        }
        let role = Rc::clone(&self.role);
        let synchronizer = LogSynchronizer::new(LogSynchronizerParams {
            namespace: self.namespace.clone(),
            shard: self.shard,
            term: self.term.get(),
            runtime: self.runtime.clone(),
            wal: Rc::clone(&self.wal),
            wal_options: self.wal_options.clone(),
            wal_buffer: self.wal_buffer.clone(),
            wal_hooks: self.wal_hooks.clone(),
            applied: self.applied.clone(),
            quorum: self.quorum.clone(),
            wal_failure: self.wal_failure.clone(),
            commit_offset: Rc::clone(&self.commit_offset),
            advertised_commit_offset: Rc::clone(&self.advertised_commit_offset),
            last_appended_offset: Rc::clone(&self.last_appended_offset),
            state_applier_cond: Rc::clone(&self.state_applier_cond),
            requests,
            replies,
            on_append: Box::new(move || role.set(Role::Follower)),
            write_latency: Rc::clone(&self.metrics.write_latency),
        });
        *self.log_synchronizer.borrow_mut() = Some(Rc::clone(&synchronizer));
        Ok(synchronizer)
    }
}
