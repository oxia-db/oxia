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

//! The close of the shard, and its deletion.

use std::rc::Rc;

use oxia_proto::replication::{DeleteShardRequestView, ServingStatus};
use roble::Fs;

use super::error::LeaderError;
use super::leader_controller::LeaderController;
use crate::rpc::rpc_provider::ReplicationRpc;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    /// Closes the shard, as Go's `Close`: it stops leading, then closes the
    /// log, then the database, which it flushes.
    ///
    /// # Errors
    ///
    /// Those of [`Wal::close`] and of [`Db::close`]. The database is closed
    /// even when the log fails to.
    ///
    /// [`Wal::close`]: crate::wal::Wal::close
    /// [`Db::close`]: crate::db::Db::close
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
    ///
    /// [`Wal::delete`]: crate::wal::Wal::delete
    /// [`Db::delete`]: crate::db::Db::delete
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
}
