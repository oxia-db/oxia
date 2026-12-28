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

//! The cutover, from the freeze of the parent to the point of no return.

use std::rc::Rc;

use oxia_backoff::backoff::new_back_off_with_initial_interval;
use oxia_coord_metadata::MetadataProvider;
use oxia_proto::io::oxia::proto::v1::DataServerIdentity;
use oxia_proto::replication::FreezeShardRequest;
use tracing::info;

use super::step::{Split, Step};
use crate::error::CoordinatorError;
use crate::rpc::CoordinationProvider;
use crate::shard::ShardController;

#[cfg(test)]
#[path = "../../test/shard/split/cutover.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> ShardController<P, C> {
    /// Freezes the parent, and takes the split past the point of no return once the children have its last
    /// entries, as Go's `runCutover`, in one turn. If they don't within a round, or if its leader fails, the
    /// parent goes on in a new term, and the split starts over.
    pub(super) async fn cut_over(self: &Rc<Self>, split: &Split) -> Result<(), CoordinatorError> {
        let mut turn = self.turn().await?;
        let drained = self.drain_parent(split);
        let drained = oxia_rt::timeout(self.periods.split_round, drained).await;
        let leaders = match drained.unwrap_or(Err(CoordinatorError::DeadlineExceeded)) {
            Ok(leaders) => leaders,
            Err(error) => {
                // It logs its error, and tries again
                let _ = self.elect(&mut turn, None, None).await;
                return Err(error);
            }
        };
        // If it fails, only the status tells whether it was applied: the parent stays frozen until it is read
        let split = self.store_step(split, Step::Finalize { leaders }).await?;
        self.metrics.term.record(split.parent.term);
        info!(
            shard = self.shard,
            term = split.parent.term,
            "The children have all the data, the split is past the point of no return"
        );
        Ok(())
    }

    /// Freezes the parent, and waits until the children have applied its last entry, as
    /// [`wait_for_children`](Self::wait_for_children).
    async fn drain_parent(
        &self,
        split: &Split,
    ) -> Result<Vec<DataServerIdentity>, CoordinatorError> {
        let request = FreezeShardRequest {
            namespace: self.namespace.clone().into(),
            shard: self.shard,
            term: split.parent.term,
            frozen: true,
            ..Default::default()
        };
        let mut back_off = new_back_off_with_initial_interval(self.periods.catch_up);
        loop {
            // Each time, for a leader that doesn't lead any more to end the wait
            let frozen = self.provider.freeze_shard(&split.parent.leader, &request);
            let last = frozen.await?.head_offset;
            let wait = back_off.next().unwrap_or_default();
            let applied = self.wait_for_children(split, last);
            if let Ok(leaders) = oxia_rt::timeout(wait, applied).await {
                return Ok(leaders);
            }
        }
    }
}
