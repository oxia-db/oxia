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

//! A split, from its start to its end.

use std::rc::Rc;
use std::time::Instant;

use oxia_async::Tasks;
use oxia_metadata::error::MetadataError;
use oxia_metadata::{MetadataProvider, Outcome};
use oxia_proto::io::oxia::proto::v1::{
    DataServerIdentity, HashRange, ShardMetadata, ShardStatus, SplitMetadata, SplitPhase,
};
use tracing::{info, warn};

use super::step::split_of;
use crate::error::CoordinatorError;
use crate::rpc::CoordinationProvider;
use crate::shard::ShardController;
use crate::shard::shard_controller::Turn;

#[cfg(test)]
#[path = "../../test/shard/split/split.rs"]
mod tests;

/// The shards that a split makes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SplitChildren {
    /// The one with the hashes up to the split point.
    pub left: i64,
    /// The one with the others.
    pub right: i64,
}

impl<P: MetadataProvider, C: CoordinationProvider> ShardController<P, C> {
    /// Starts a split of the shard after the hash `split_point`, or in its middle, into two children that are
    /// placed on `ensembles`, the left one first, as Go's `InitiateSplit`. It returns once the split is stored:
    /// the controller goes on with it until the owner [hears](crate::shard::ShardOwner::split_ended) of its end. A
    /// caller that goes away doesn't stop it.
    ///
    /// # Errors
    ///
    /// - The shard can't be split now, or not there. Nothing has changed then.
    /// - The change of the status failed. It may have been applied all the same, and the split goes on then.
    pub async fn split(
        self: &Rc<Self>,
        split_point: Option<u32>,
        ensembles: [Vec<DataServerIdentity>; 2],
    ) -> Result<SplitChildren, CoordinatorError> {
        let controller = Rc::clone(self);
        let started = self.tasks.run(async move {
            let mut turn = controller.turn().await?;
            if turn.is_election_due {
                // A leader that is stored may never have led
                return Err(controller.not_splittable("is not in steady state"));
            }
            // Before it takes the ids. The namespace may be deleted until it is stored
            let status = controller.metadata.status().await?;
            let namespace = status.namespaces.get(&controller.namespace);
            let parent = namespace.and_then(|namespace| namespace.shards.get(&controller.shard));
            controller.check_split(parent, split_point)?;
            let left = controller.metadata.allocate_shard_ids(2).await?;
            let children = SplitChildren {
                left,
                right: left + 1,
            };
            let started = controller
                .store_split(split_point, children, ensembles)
                .await;
            // Also after a failure. If it wasn't applied, the worker finds no split, and ends
            controller.start_split(&mut turn);
            started.map(|()| children)
        });
        started.await.unwrap_or(Err(CoordinatorError::ShardClosed))
    }

    async fn store_split(
        &self,
        split_point: Option<u32>,
        ids: SplitChildren,
        [left, right]: [Vec<DataServerIdentity>; 2],
    ) -> Result<(), CoordinatorError> {
        let stored = self
            .metadata
            .patch_namespace_status(&self.namespace, |namespace| {
                let parent = namespace.shards.get(&self.shard);
                let (parent, point) = match self.check_split(parent, split_point) {
                    Ok(checked) => checked,
                    Err(error) => return Outcome::Unchanged(Err(error)),
                };
                let split = SplitMetadata {
                    phase: SplitPhase::Bootstrap.into(),
                    split_point: point,
                    ..Default::default()
                };
                let mut parent = parent.clone();
                let range = &parent.int32_hash_range;
                let halves = [
                    (ids.left, left, (range.min, point)),
                    (ids.right, right, (point + 1, range.max)),
                ];
                for (id, ensemble, (min, max)) in halves {
                    let child = ShardMetadata {
                        // As Go's, though it has no leader
                        status: ShardStatus::SteadyState.into(),
                        // Before that of any parent: no bootstrap has begun
                        term: -1,
                        ensemble,
                        int32_hash_range: HashRange {
                            min,
                            max,
                            ..Default::default()
                        }
                        .into(),
                        split: SplitMetadata {
                            parent_shard_id: self.shard,
                            ..split.clone()
                        }
                        .into(),
                        ..Default::default()
                    };
                    namespace.shards.insert(id, child);
                }
                parent.split = SplitMetadata {
                    child_shard_ids: vec![ids.left, ids.right],
                    ..split
                }
                .into();
                namespace.shards.insert(self.shard, parent);
                Outcome::Changed(Ok(point))
            });
        let split_point = stored.await??;
        info!(
            shard = self.shard,
            left = ids.left,
            right = ids.right,
            split_point,
            "Started a split of the shard"
        );
        Ok(())
    }

    /// The shard, with the last hash of its left half, if it can be split now, as Go's `validateSplitParent`.
    fn check_split<'a>(
        &self,
        shard: Option<&'a ShardMetadata>,
        split_point: Option<u32>,
    ) -> Result<(&'a ShardMetadata, u32), CoordinatorError> {
        let shard = shard.ok_or_else(|| MetadataError::ShardMissing {
            namespace: self.namespace.clone(),
            id: self.shard,
        })?;
        let HashRange { min, max, .. } = *shard.int32_hash_range;
        let reason = if shard.status_or_default() != ShardStatus::SteadyState {
            "is not in steady state"
        } else if shard.split.is_set() {
            "already has an active split"
        } else if shard.ensemble_change.is_set() || !shard.pending_delete_shard_nodes.is_empty() {
            "has pending ensemble changes"
        } else if max <= min {
            "hash range is too small to split"
        } else {
            let point = split_point.unwrap_or(min + (max - min) / 2);
            if point < min || point >= max {
                return Err(CoordinatorError::SplitPointInvalid { point, min, max });
            }
            return Ok((shard, point));
        };
        Err(self.not_splittable(reason))
    }

    fn not_splittable(&self, reason: &'static str) -> CoordinatorError {
        CoordinatorError::ShardNotSplittable {
            shard: self.shard,
            reason,
        }
    }

    /// Starts the worker that goes on with the split that is stored.
    pub(in crate::shard) fn start_split(self: &Rc<Self>, turn: &mut Turn) {
        let split = Tasks::new(self.tasks.ctx().child_token());
        let (controller, ctx) = (Rc::clone(self), split.ctx().clone());
        split.spawn(async move {
            // Nothing is cut in the middle of a store: the metadata goes on with it
            ctx.run_until_cancelled(controller.run_split()).await;
        });
        turn.split = Some(split);
    }

    /// Takes the steps of the split until it ends, as Go's `run`.
    async fn run_split(self: Rc<Self>) {
        let deadline = Instant::now() + self.periods.split;
        loop {
            match self.take_step(deadline).await {
                Ok(true) => {}
                Ok(false) => return,
                Err(error) => {
                    warn!(shard = self.shard, %error, "A step of the split failed, retrying later");
                    oxia_rt::sleep(self.periods.retry).await;
                }
            }
        }
    }

    /// Takes the next step of the split that is stored, and says whether there may be another one. A split that
    /// isn't past the point of no return by the `deadline` is given up.
    async fn take_step(self: &Rc<Self>, deadline: Instant) -> Result<bool, CoordinatorError> {
        let status = self.metadata.status().await?;
        let stored = status.namespaces.get(&self.namespace);
        let shard = stored.and_then(|namespace| namespace.shards.get(&self.shard));
        let (Some(namespace), Some(shard)) = (stored, shard) else {
            return Ok(false);
        };
        let is_deleting = shard.status_or_default() == ShardStatus::Deleting;
        let Some(split) = split_of(namespace, self.shard) else {
            // Not as the last step returns, whose store can be applied though it seems to fail
            Rc::clone(&self.owner).split_ended(&self.namespace, namespace);
            if is_deleting {
                self.delete();
            }
            return Ok(false);
        };
        if is_deleting {
            // With its namespace: the deletion of the parent has the children too
            return Ok(false);
        }
        let metadata = &split.parent.split;
        let phase = metadata.phase_or_default();
        let left = deadline.saturating_duration_since(Instant::now());
        let term = split.parent.term;
        // The streams to the children ended with the term that they were opened in
        let is_observed = metadata.parent_term_at_bootstrap == term;
        let has_begun = split.children.iter().any(|(_, child)| child.term == term);
        if phase == SplitPhase::Finalize {
            self.complete(&split).await?;
        } else if left.is_zero() || split.children.len() < metadata.child_shard_ids.len() {
            self.abort(&split).await?;
        } else if phase == SplitPhase::Cutover && is_observed {
            self.cut_over(&split).await?;
        } else if phase == SplitPhase::CatchUp && is_observed {
            let step = oxia_rt::timeout(left, self.catch_up(&split));
            step.await.unwrap_or(Ok(()))?;
        } else if has_begun && self.bootstrap_term.get() != Some(term) {
            // Another coordinator has begun this bootstrap, and may still empty members, which refuse it in a new
            // term. An election is never cut, as the parent would stay without a leader
            self.elect(&mut *self.turn().await?, None, None).await?;
        } else {
            let step = oxia_rt::timeout(left, self.bootstrap(&split));
            step.await.unwrap_or(Ok(()))?;
        }
        Ok(true)
    }
}
