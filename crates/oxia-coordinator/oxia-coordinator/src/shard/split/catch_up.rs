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

//! The catch-up of the children with their parent.

use futures_util::StreamExt;
use futures_util::future::join_all;
use futures_util::stream::FuturesUnordered;
use oxia_coord_metadata::MetadataProvider;
use oxia_proto::io::oxia::proto::v1::DataServerIdentity;

use super::step::{Split, Step};
use crate::error::CoordinatorError;
use crate::rpc::CoordinationProvider;
use crate::shard::ShardController;
use crate::shard::election::majority;

#[cfg(test)]
#[path = "../../test/shard/split/catch_up.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> ShardController<P, C> {
    /// Waits until the children have what the parent has committed as this starts, or until the round ends, as a
    /// round of Go's `runCatchUp`. The parent takes writes meanwhile, so the next round asks for more.
    pub(super) async fn catch_up(&self, split: &Split) -> Result<(), CoordinatorError> {
        let status = self.member_status(&split.parent.leader).await?;
        let caught_up = self.wait_for_children(split, status.commit_offset);
        let round = self.periods.split_round;
        if oxia_rt::timeout(round, caught_up).await.is_ok() {
            self.store_step(split, Step::Cutover).await?;
        }
        Ok(())
    }

    /// Waits until a majority of the members of each child has applied the entries of the parent up to `offset`,
    /// and returns one of those members of each, as Go's `waitForChildCommitOffset`.
    ///
    /// The parent is deleted in the end, so the loss of one member may not take the data of a child along. And
    /// they have to apply the entries, not only receive them: those of the other child are left out then.
    pub(super) async fn wait_for_children(
        &self,
        split: &Split,
        offset: i64,
    ) -> Vec<DataServerIdentity> {
        let children = split.children.iter().map(async |(id, child)| {
            let members = child.ensemble.iter().map(async |member| {
                self.wait_for_follower(*id, member, offset).await;
                member.clone()
            });
            let mut applied: FuturesUnordered<_> = members.collect();
            for _ in 1..majority(child.ensemble.len()) {
                applied.next().await;
            }
            // coverage-ignore: a child has members
            applied.next().await.unwrap_or_default()
        });
        join_all(children).await
    }
}
