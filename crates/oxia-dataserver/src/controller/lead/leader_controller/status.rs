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

use oxia_proto::replication::{
    FreezeShardRequestView, FreezeShardResponse, GetStatusResponse, ServingStatus, TermFeatures,
};
use roble::Fs;

use super::error::LeaderError;
use super::leader_controller::LeaderController;
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::wal::INVALID_OFFSET;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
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
}
