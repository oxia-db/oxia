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

//! The start of the streams from the parent to its children.

use futures_util::future::join_all;
use oxia_coord_metadata::MetadataProvider;
use oxia_proto::io::oxia::proto::v1::{
    DataServerIdentity, HashRange, Int32HashRange, ShardMetadata, ShardStatus,
};
use oxia_proto::replication::{
    AddFollowerRequest, DeleteShardRequest, EntryId, FollowerFeatures, NewTermOptions,
    NewTermRequest, RemoveObserverRequest,
};
use tracing::{info, warn};

use super::step::{NEVER_BEGUN, Split, Step};
use crate::error::CoordinatorError;
use crate::rpc::CoordinationProvider;
use crate::shard::ShardController;
use crate::shard::election::majority;

#[cfg(test)]
#[path = "../../test/shard/split/bootstrap.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> ShardController<P, C> {
    /// Empties the members of the children, and has the leader of the parent stream its data to them, as Go's
    /// `runBootstrap`. It can be repeated, by the coordinator that began it in this term.
    pub(super) async fn bootstrap(&self, split: &Split) -> Result<(), CoordinatorError> {
        if split.parent.status_or_default() != ShardStatus::SteadyState {
            return Err(CoordinatorError::SplitNotReady("the parent has no leader"));
        }
        // Before any call, as only one coordinator gets this far in a term
        let stored = self.store_step(split, Step::Bootstrap).await?;
        self.bootstrap_term.set(Some(split.parent.term));
        // Those of an earlier try. A member that was emptied under its stream would go on in the middle
        self.remove_observers(split).await?;
        // By what was stored before: Go's children don't start in this term, so it can't tell either
        let has_begun = split.children.iter().any(|(_, c)| c.term != NEVER_BEGUN);
        let Split { parent, children } = &stored;
        let config = self.metadata.config().await?;
        let options = config.term_options(&self.namespace);
        // All of them first: a stream starts with a snapshot, for nothing if another member can't be emptied
        let emptied = children
            .iter()
            .map(|(id, child)| self.empty_members(parent.term, *id, child, &options, has_begun));
        let emptied = join_all(emptied).await.into_iter();
        let emptied = emptied.collect::<Result<Vec<_>, _>>()?;
        let mut leaders = Vec::new();
        for ((id, child), observers) in children.iter().zip(&emptied) {
            self.add_observers(parent, *id, child, observers).await?;
            // Any of them. The id spreads those of the children
            let leader = observers[id.unsigned_abs() as usize % observers.len()];
            leaders.push(leader.clone());
        }
        self.store_step(&stored, Step::CatchUp { leaders }).await?;
        Ok(())
    }

    /// Takes the members of the child `id` to `term`, that of the parent, without any data, and returns them.
    ///
    /// In the first bootstrap of a split, a majority is enough: the others have no data. Once a split `has_begun`,
    /// it takes all of them. One that keeps entries of an earlier term could lead the child in the end, with
    /// entries that the parent never committed.
    async fn empty_members<'a>(
        &self,
        term: i64,
        id: i64,
        child: &'a ShardMetadata,
        options: &NewTermOptions,
        has_begun: bool,
    ) -> Result<Vec<&'a DataServerIdentity>, CoordinatorError> {
        let request = NewTermRequest {
            namespace: self.namespace.clone().into(),
            shard: id,
            // The streams of the parent are of its term, and only open to a member that is in it
            term,
            options: options.clone().into(),
            ..Default::default()
        };
        let members = child.ensemble.iter();
        let emptied = members.map(|member| self.empty_member(member, &request));
        let emptied = join_all(emptied).await;
        let (mut empty, mut errors) = (Vec::new(), Vec::new());
        for (member, emptied) in child.ensemble.iter().zip(emptied) {
            match emptied {
                Ok(()) => empty.push(member),
                Err(error) => {
                    let data_server = member.name_or_default();
                    warn!(shard = id, data_server, %error, "Failed to empty a member of the child");
                    errors.push(error);
                }
            }
        }
        if has_begun && !errors.is_empty() {
            return Err(CoordinatorError::SplitNotReady(
                "a member of a child may still have entries of an earlier term of the parent",
            ));
        }
        if empty.len() < majority(child.ensemble.len()) {
            return Err(CoordinatorError::QuorumMissing(errors));
        }
        Ok(empty)
    }

    /// Has `observers`, members of the child `id`, observe the leader of `parent`. Those that couldn't be emptied
    /// aren't among them: they may tell of data that the stream is about to replace, as if they had it. They get
    /// theirs from the leader of the child, once it has one.
    async fn add_observers(
        &self,
        parent: &ShardMetadata,
        id: i64,
        child: &ShardMetadata,
        observers: &[&DataServerIdentity],
    ) -> Result<(), CoordinatorError> {
        // The child gets the features that are enabled on the parent, and no election of the child would
        // succeed past the point of no return if a member lacked one: the leader refuses the child now
        let supported = self.common_features(child);
        for member in observers {
            let request = AddFollowerRequest {
                namespace: self.namespace.clone().into(),
                shard: self.shard,
                term: parent.term,
                follower_name: member.internal.clone().into(),
                follower_head_entry_id: EntryId {
                    term: -1,
                    offset: -1,
                    ..Default::default()
                }
                .into(),
                observer: true,
                target_shard: Some(id),
                split_hash_range: range(&child.int32_hash_range).into(),
                // By which the child tells which of the notifications of the parent are its own
                split_parent_hash_range: range(&parent.int32_hash_range).into(),
                follower_features: FollowerFeatures {
                    supported: supported.clone(),
                    ..Default::default()
                }
                .into(),
                ..Default::default()
            };
            self.provider.add_follower(&parent.leader, &request).await?;
        }
        info!(
            shard = self.shard,
            term = parent.term,
            child = id,
            observers = ?observers.iter().map(|m| m.name_or_default()).collect::<Vec<_>>(),
            "The members of the child observe the parent"
        );
        Ok(())
    }

    /// Takes `member` to the term of `request`, without any data. It may have some of an earlier term of the
    /// parent, whose streams an election has ended.
    async fn empty_member(
        &self,
        member: &DataServerIdentity,
        request: &NewTermRequest,
    ) -> Result<(), CoordinatorError> {
        let deletion = DeleteShardRequest {
            namespace: request.namespace.clone(),
            shard: request.shard,
            term: request.term,
            ..Default::default()
        };
        self.provider.delete_shard(member, &deletion).await?;
        let fenced = self.provider.new_term(member, request).await?;
        if fenced.head_entry_id.offset >= 0 {
            // The parent's leader of the earlier term came in between
            return Err(CoordinatorError::SplitNotReady(
                "a member of a child isn't empty",
            ));
        }
        Ok(())
    }

    /// Ends the streams of the leader of the parent to the members of the children.
    async fn remove_observers(&self, split: &Split) -> Result<(), CoordinatorError> {
        let Split { parent, children } = split;
        // A new term has ended those of the ones before
        for (id, child) in children.iter().filter(|(_, c)| c.term == parent.term) {
            for member in &child.ensemble {
                let request = RemoveObserverRequest {
                    namespace: self.namespace.clone().into(),
                    shard: self.shard,
                    term: parent.term,
                    follower_name: member.internal.clone().into(),
                    target_shard: *id,
                    ..Default::default()
                };
                let removed = self.provider.remove_observer(&parent.leader, &request);
                removed.await?;
            }
        }
        Ok(())
    }
}

fn range(range: &HashRange) -> Int32HashRange {
    Int32HashRange {
        min_hash_inclusive: range.min,
        max_hash_inclusive: range.max,
        ..Default::default()
    }
}
