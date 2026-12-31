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

//! The deletion of the shard, and of the copies of the members that left it.

use std::rc::Rc;

use oxia_coord_metadata::{MetadataProvider, Outcome};
use oxia_proto::io::oxia::proto::v1::{DataServerIdentity, ShardMetadata};
use oxia_proto::replication::DeleteShardRequest;
use tracing::{info, warn};

use super::ShardController;
use super::ensemble::is_same;
use super::shard_controller::Turn;
use crate::error::CtlError;
use crate::rpc::CoordinationProvider;

#[cfg(test)]
#[path = "../test/shard/deletion.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> ShardController<P, C> {
    /// Deletes the shard from its members, then its status, and tells the owner. It tries until it has, as
    /// Go's `Delete`. The status says that the shard is being deleted already, so that no election brings it
    /// back.
    pub fn delete(self: &Rc<Self>) {
        if self.is_deleting.replace(true) {
            return;
        }
        let controller = Rc::clone(self);
        self.tasks.spawn(async move {
            while let Ok(mut turn) = controller.turn().await {
                let Err(error) = controller.delete_shard(&mut turn).await else {
                    return;
                };
                drop(turn);
                warn!(shard = controller.shard, %error, "Failed to delete the shard, retrying later");
                // The next turn hears that the controller closes
                let _ = controller.pause(controller.periods.retry).await;
            }
        });
    }

    async fn delete_shard(&self, turn: &mut Turn) -> Result<(), CtlError> {
        info!(shard = self.shard, "Deleting the shard");
        // They may still fence a member, which would create the shard there again
        turn.end_workers().await;
        // One that is gone was deleted by the last try, whose store was applied though it failed
        if let Some(shard) = self.stored(self.shard).await? {
            self.delete_copies(self.shard, &shard).await?;
            // The namespace is deleted in the middle of a split. The children go once the leader of the parent
            // doesn't stream to their members any more, which would create them there again. The status of the
            // parent goes last, as nothing else knows of them
            for &child in &shard.split.child_shard_ids {
                if let Some(stored) = self.stored(child).await? {
                    self.delete_copies(child, &stored).await?;
                    let deleted = self.metadata.delete_shard_status(&self.namespace, child);
                    deleted.await?;
                }
            }
            let deleted = self
                .metadata
                .delete_shard_status(&self.namespace, self.shard);
            deleted.await?;
        }
        self.owner.shard_deleted(self.shard);
        Ok(())
    }

    /// Deletes `shard`, whose id is `id`, from its data servers.
    async fn delete_copies(&self, id: i64, shard: &ShardMetadata) -> Result<(), CtlError> {
        // The leader first: it opens its stream to a member that is deleted before it again, which creates another copy
        // there, and nothing would delete that one
        let mut members: Vec<_> = shard.ensemble.iter().collect();
        members.sort_by_key(|member| !is_same(member, &shard.leader));
        for member in members {
            self.delete_copy(id, member, shard.term).await?;
        }
        // These may be gone for good, and don't hold up the deletion
        let left = shard.pending_delete_shard_nodes.iter();
        let from = shard
            .ensemble_change
            .as_option()
            .map(|change| &*change.from);
        for data_server in left.chain(from) {
            // It logs its error
            let _ = self.delete_copy(id, data_server, shard.term).await;
        }
        Ok(())
    }

    /// Deletes the shard from the data servers that left its ensemble, then from the pending deletions, as
    /// Go's `handlePendingDeleteShard`. One that fails, such as a dead one that was replaced, is tried again in
    /// the next round.
    ///
    /// It takes no turn, for which an election would wait as long as a dead data server doesn't answer: a data
    /// server that is a member again by then is in a later term, and refuses the deletion.
    pub(super) async fn delete_removed_copies(&self) {
        // The next round tries again
        let Ok(Some(shard)) = self.stored(self.shard).await else {
            return;
        };
        let mut deleted = Vec::new();
        for data_server in &shard.pending_delete_shard_nodes {
            if self
                .delete_copy(self.shard, data_server, shard.term)
                .await
                .is_ok()
            {
                deleted.push(data_server.name_or_default());
            }
        }
        if deleted.is_empty() {
            return;
        }
        let removed = self
            .metadata
            .patch_shard_status(&self.namespace, self.shard, |current| {
                // In a later term, it may have been a member again, and have left again, with another copy
                if current.term == shard.term {
                    let pending = &mut current.pending_delete_shard_nodes;
                    pending.retain(|data_server| !deleted.contains(&data_server.name_or_default()));
                    return Outcome::Changed(());
                }
                Outcome::Unchanged(())
            });
        if let Err(error) = removed.await {
            warn!(shard = self.shard, %error, "Failed to store the deletion of the removed copies, retrying later");
        }
    }

    /// Deletes the copy of the shard `id` on `data_server`, unless it is in a later term than `term`.
    async fn delete_copy(
        &self,
        id: i64,
        data_server: &DataServerIdentity,
        term: i64,
    ) -> Result<(), CtlError> {
        let request = DeleteShardRequest {
            namespace: self.namespace.clone().into(),
            shard: id,
            term,
            ..Default::default()
        };
        let deleted = self.provider.delete_shard(data_server, &request);
        let deleted = self.tasks.ctx().run_until_cancelled(deleted).await;
        let data_server = data_server.name_or_default();
        match deleted.unwrap_or(Err(CtlError::ShardClosed)) {
            Ok(_) => {
                info!(
                    shard = id,
                    data_server, "Deleted the shard from the data server"
                );
                Ok(())
            }
            Err(error) => {
                warn!(shard = id, data_server, %error, "Failed to delete the shard from the data server");
                Err(error)
            }
        }
    }
}
