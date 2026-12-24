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

use roble::Fs;

use super::leader_controller::LeaderController;
use crate::controller::term::Role;
use crate::error::LeaderError;
use crate::rpc::rpc_provider::ReplicationRpc;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    /// Closes the shard, as Go's `Close`: it stops leading, then closes the
    /// log, then the database, which it flushes.
    ///
    /// # Errors
    ///
    /// Those of [`ShardWal::close`] and of [`Db::close`]. The database is closed
    /// even when the log fails to.
    ///
    /// [`ShardWal::close`]: crate::wal::ShardWal::close
    /// [`Db::close`]: oxia_db::Db::close
    pub async fn close(&self) -> Result<(), LeaderError> {
        let _role = self.role.write().await;
        self.shut_down(false).await
    }

    /// Closes the shard, and removes its log and its database, as Go's
    /// `DeleteShard` does in `term`.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::Closed`]: the shard is closed.
    /// - [`LeaderError::InvalidTerm`]: the term is before the shard's, which
    ///   closes it.
    /// - Those of [`ShardWal::delete`] and of [`Db::delete`].
    ///
    /// [`ShardWal::delete`]: crate::wal::ShardWal::delete
    /// [`Db::delete`]: oxia_db::Db::delete
    pub async fn delete_shard(&self, term: i64) -> Result<(), LeaderError> {
        let _role = self.role.write().await;
        if self.db.borrow().is_none() {
            return Err(LeaderError::Closed);
        }
        let current = self.term();
        if term < current {
            tracing::warn!(
                namespace = self.namespace,
                shard = self.shard,
                term = current,
                new_term = term,
                "Invalid term when deleting shard"
            );
            let _ = self.shut_down(false).await;
            return Err(LeaderError::InvalidTerm { term, current });
        }
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term = current,
            "Deleting shard"
        );
        self.shut_down(true).await
    }

    async fn shut_down(&self, delete: bool) -> Result<(), LeaderError> {
        self.state.borrow_mut().role = Role::NotMember;
        self.stop_leading().await;
        self.reads.close();
        self.reads.wait_idle().await;
        let Some(db) = self.db.borrow_mut().take() else {
            return Ok(());
        };
        let wal = if delete {
            self.wal.clone().delete().await
        } else {
            self.wal.clone().close().await
        };
        // The hooks of the log held the database only weakly, and the log
        // dropped them as it closed; the applier and the reads ended before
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
