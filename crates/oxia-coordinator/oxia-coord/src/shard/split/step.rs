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

//! What the steps of a split store.

use std::mem;

use oxia_coord_metadata::{MetadataProvider, Outcome};
use oxia_proto::io::oxia::proto::v1::{
    DataServerIdentity, NamespaceStatus, ShardMetadata, ShardStatus, SplitPhase,
};

use crate::error::CoordinatorError;
use crate::shard::ShardController;

#[cfg(test)]
#[path = "../../test/shard/split/step.rs"]
mod tests;

/// The term of the children of a split of which no bootstrap has begun, before that of any parent. Those of a split
/// that Go's coordinator started are in the term 0, which can be that of a parent.
pub(super) const NEVER_BEGUN: i64 = -1;

/// The parent of a split and its children, as they are stored.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Split {
    pub(super) parent: ShardMetadata,
    /// With their ids, in the order of their hash ranges.
    pub(super) children: Vec<(i64, ShardMetadata)>,
}

/// A change of a [`Split`], which is stored at once: all of it, or nothing.
#[derive(Debug)]
pub(super) enum Step {
    /// The members of the children are about to be fenced in the term of the parent. It is stored before they
    /// are, as a data server refuses to delete a shard in an earlier term than its own.
    Bootstrap,
    /// A majority of each child observes the parent.
    CatchUp {
        /// One of those members of each child.
        leaders: Vec<DataServerIdentity>,
    },
    /// The children have caught up, and the parent is about to be frozen.
    Cutover,
    /// The point of no return: a majority of each child has all of its data.
    Finalize {
        /// One of those members of each child.
        leaders: Vec<DataServerIdentity>,
    },
    /// The children take the place of the parent.
    Complete,
    /// The parent stays, and the children go.
    Abort,
}

impl<P: MetadataProvider, C> ShardController<P, C> {
    /// Stores `step`, unless the parent has changed since it was `seen`, and returns the split as it is then.
    ///
    /// # Errors
    ///
    /// - [`SplitOutdated`](CoordinatorError::SplitOutdated): an election of the parent, or the deletion of the
    ///   namespace, came first.
    /// - The store failed. It may have been applied all the same.
    pub(super) async fn store_step(
        &self,
        seen: &Split,
        step: Step,
    ) -> Result<Split, CoordinatorError> {
        let stored = self
            .metadata
            .patch_namespace_status(&self.namespace, |namespace| {
                let split = split_of(namespace, self.shard).filter(|split| {
                    let (parent, seen) = (&split.parent, &seen.parent);
                    parent.term == seen.term
                        && parent.status == seen.status
                        && parent.split == seen.split
                });
                let Some(mut split) = split else {
                    return Outcome::Unchanged(Err(CoordinatorError::SplitOutdated));
                };
                step.make(&mut split);
                let children = split.children.iter().cloned();
                namespace.shards.extend(children);
                namespace.shards.insert(self.shard, split.parent.clone());
                Outcome::Changed(Ok(split))
            });
        stored.await?
    }
}

/// The split of the shard `id` of `namespace`, with the children that are left. None if it isn't being split.
pub(super) fn split_of(namespace: &NamespaceStatus, id: i64) -> Option<Split> {
    let parent = namespace.shards.get(&id)?;
    let children = parent.split.as_option()?.child_shard_ids.iter();
    let children = children.filter_map(|id| Some((*id, namespace.shards.get(id)?.clone())));
    Some(Split {
        children: children.collect(),
        parent: parent.clone(),
    })
}

impl Step {
    fn make(self, split: &mut Split) {
        let Split { parent, children } = split;
        let phase = match self {
            Step::Bootstrap => {
                for (_, child) in children {
                    child.term = parent.term;
                    child.leader = None.into();
                }
                SplitPhase::Bootstrap
            }
            Step::CatchUp { leaders } => {
                let term = parent.term;
                let split = parent.split.get_or_insert_default();
                split.parent_term_at_bootstrap = term;
                split.child_leaders_at_bootstrap.clear();
                for ((id, child), leader) in children.iter_mut().zip(leaders) {
                    let address = leader.internal.clone();
                    split.child_leaders_at_bootstrap.insert(*id, address);
                    child.leader = leader.into();
                }
                SplitPhase::CatchUp
            }
            Step::Cutover => SplitPhase::Cutover,
            Step::Finalize { leaders } => {
                for ((_, child), leader) in children.iter_mut().zip(leaders) {
                    child.leader = leader.into();
                }
                parent.term += 1;
                parent.leader = None.into();
                parent.status = ShardStatus::Election.into();
                SplitPhase::Finalize
            }
            Step::Complete => {
                for (_, child) in children {
                    child.split = None.into();
                    child.leader = None.into();
                    child.status = ShardStatus::Election.into();
                }
                parent.split = None.into();
                parent.status = ShardStatus::Deleting.into();
                return;
            }
            Step::Abort => {
                for (_, child) in children {
                    child.split = None.into();
                    child.leader = None.into();
                    child.status = ShardStatus::Deleting.into();
                    // One that doesn't answer may be why the split ends, and doesn't hold up the deletion
                    child.pending_delete_shard_nodes = mem::take(&mut child.ensemble);
                }
                parent.split = None.into();
                return;
            }
        };
        let Split { parent, children } = split;
        parent.split.get_or_insert_default().phase = phase.into();
        for (_, child) in children {
            child.split.get_or_insert_default().phase = phase.into();
        }
    }
}
