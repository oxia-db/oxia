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

//! The two ends of a split: the children take the place of the parent, or the parent stays.

use std::rc::Rc;

use oxia_coord_metadata::MetadataProvider;
use oxia_proto::replication::NewTermRequest;
use tracing::{info, warn};

use super::step::{Split, Step};
use crate::error::CoordinatorError;
use crate::rpc::CoordinationProvider;
use crate::shard::ShardController;

#[cfg(test)]
#[path = "../../test/shard/split/end.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> ShardController<P, C> {
    /// Ends the parent for good, and has the children take its place, as Go's `runFinalize`. It can be repeated.
    ///
    /// Go's elects the children first. Here they are elected as shards of their own, as their data is safe
    /// already: a majority of each has it.
    pub(super) async fn complete(&self, split: &Split) -> Result<(), CoordinatorError> {
        let parent = &split.parent;
        if split.children.len() < parent.split.child_shard_ids.len() {
            // Such as in a status that was edited by hand. The parent may be all that is left of its data
            return Err(CoordinatorError::SplitNotReady("a child is gone"));
        }
        let mut turn = self.turn().await?;
        // They would have the last leader go on
        if let Some(term) = turn.term.take() {
            term.close().await;
        }
        let request = NewTermRequest {
            namespace: self.namespace.clone().into(),
            shard: self.shard,
            term: parent.term,
            ..Default::default()
        };
        // The clients could still read from the parent otherwise, while a child takes writes
        self.fence(&request, parent).await?;
        self.store_step(split, Step::Complete).await?;
        info!(shard = self.shard, "The split is complete");
        Ok(())
    }

    /// Gives up a split that isn't past the point of no return, as Go's `abort`: the parent goes on alone, and
    /// the children are deleted. If the parent needs a new term first, that is all that this does: the next try
    /// goes on from there.
    pub(super) async fn abort(self: &Rc<Self>, split: &Split) -> Result<(), CoordinatorError> {
        let mut turn = self.turn().await?;
        let term = split.parent.term;
        if split.children.iter().any(|(_, child)| child.term == term) {
            // The parent may stream to the children, which would create them again on their members, or be
            // frozen. A new term ends both
            self.elect(&mut turn, None, None).await?;
            return Ok(());
        }
        self.store_step(split, Step::Abort).await?;
        warn!(shard = self.shard, "The split is given up");
        Ok(())
    }
}
