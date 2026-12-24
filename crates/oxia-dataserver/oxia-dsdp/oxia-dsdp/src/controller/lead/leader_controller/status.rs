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

//! The freeze of the shard and its status.

use roble::Fs;

use super::leader_controller::LeaderController;
use crate::controller::term::{Role, ShardStatus};
use crate::error::LeaderError;
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::wal::INVALID_OFFSET;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    /// Sets the write-freeze of the shard in `term` to `frozen`, as Go's
    /// `Freeze`. A frozen leader refuses the new proposals, with
    /// [`LeaderError::NotLeader`] so that the clients route their writes
    /// again, without fencing itself: the cursors
    /// of its followers and observers keep streaming its log, while its head
    /// stops advancing. A split freezes its parent so that the children reach
    /// its last entry before it is fenced. A new term clears it.
    ///
    /// It returns the head offset, which while frozen is the last offset that
    /// the children must reach: a freeze returns once the writes accepted
    /// before it are durable.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::Closed`]: the shard is closed.
    /// - [`LeaderError::InvalidTerm`]: the term isn't the shard's.
    /// - [`LeaderError::InvalidStatus`]: the shard doesn't lead.
    /// - [`LeaderError::Rewinding`]: an append failed meanwhile, and the log
    ///   dropped the writes after it.
    pub async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, LeaderError> {
        let _role = self.role.write().await;
        if self.db.borrow().is_none() {
            return Err(LeaderError::Closed);
        }
        {
            let mut state = self.state.borrow_mut();
            if term != state.term {
                return Err(LeaderError::InvalidTerm {
                    term,
                    current: state.term,
                });
            }
            if state.role != Role::Leader {
                return Err(LeaderError::InvalidStatus { role: state.role });
            }
            state.frozen = frozen;
        }
        // The writes accepted before the freeze are in the log, but the head
        // offset covers them only once they are durable
        if frozen {
            self.wait_proposed(self.rewinds()).await?;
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
            frozen,
            term,
            head_offset,
            "Set shard write-freeze"
        );
        Ok(head_offset)
    }

    /// The status of the shard, as Go's `GetStatus`, with the statistics of
    /// its database while it has one.
    pub async fn get_status(&self) -> ShardStatus {
        let _role = self.role.read().await;
        let db = self.db.borrow().clone();
        let stats = match db {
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
        ShardStatus {
            term: state.term,
            role: state.role,
            head_offset,
            commit_offset,
            stats,
            term_features: Some(state.term_options.features.clone()),
        }
    }
}
