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

use std::ops::RangeInclusive;
use std::time::{Duration, Instant};

use buffa::MessageField;
use oxia_error::{Code, Status};
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::Int32HashRange;
use oxia_proto::replication::{AddFollowerRequest, EntryId, FollowerFeatures, NewTermOptions};

use super::calls::{RETRY_LIMIT, retry};
use super::cluster::Cluster;
use super::coordinator::{Coordinator, most_up_to_date};

#[cfg(test)]
#[path = "test/split.rs"]
mod tests;

/// How long a split waits for the children to reach an entry of the parent
/// before it looks at the parent again, as Go's `DefaultCatchUpRoundTimeout`.
const CATCH_UP_ROUND: Duration = Duration::from_secs(10);

/// What Go's coordinator does to split the shard of a [`Coordinator`], the
/// parent, into children on the same servers, as `shard_split_controller.go`
/// does. [`run`](Self::run) makes its phases, one after the other:
///
/// 1. [`bootstrap`](Self::bootstrap): the members of the children, which hold
///    nothing, observe the leader of the parent: it sends them a snapshot, then
///    its entries.
/// 2. [`catch_up`](Self::catch_up): the children apply what the parent
///    committed, which still takes writes.
/// 3. [`cut_over`](Self::cut_over): the parent is frozen, and the children apply
///    its last entries.
/// 4. [`finalize`](Self::finalize): the parent is fenced for good, and the
///    children get leaders.
///
/// A new term of the parent before the end of the third starts the split over.
/// Its state stays in memory, as the coordinator's. What still fails after 10
/// minutes panics, where Go aborts the split.
pub struct Split<'c> {
    cluster: &'c Cluster,
    parent: &'c Coordinator<'c>,
    children: Vec<Child<'c>>,
}

struct Child<'c> {
    /// Its leader observes the parent until the split is final. Its term is the one
    /// of the parent that its members observe.
    coordinator: Coordinator<'c>,
    /// The hashes of its keys.
    range: RangeInclusive<u32>,
}

impl<'c> Split<'c> {
    /// The split of the shard of `parent`, which has the keys of all the hashes,
    /// into a child for each of `ranges`: the shards whose ids follow the parent's.
    #[must_use]
    pub fn new(
        parent: &'c Coordinator<'c>,
        ranges: impl IntoIterator<Item = RangeInclusive<u32>>,
    ) -> Self {
        let (cluster, ids) = (parent.cluster(), parent.shard() + 1..);
        let children = ids.zip(ranges).map(|(shard, range)| Child {
            coordinator: Coordinator::of_shard(cluster, shard),
            range,
        });
        Split {
            cluster,
            parent,
            children: children.collect(),
        }
    }

    /// The coordinator of child `i`, which has a leader once the split is
    /// [final](Self::finalize).
    #[must_use]
    pub fn child(&self, i: usize) -> &Coordinator<'c> {
        &self.children[i].coordinator
    }

    /// Splits the shard, as Go's controller: it tries again what fails, with its
    /// backoff.
    pub async fn run(&self) {
        retry(async || {
            self.bootstrap().await?;
            self.catch_up().await?;
            self.cut_over().await
        })
        .await;
        retry(async || self.finalize().await).await;
    }

    /// Has every member of each child observe the leader of the parent, from
    /// nothing. Those that observe it in its term already go on.
    ///
    /// # Errors
    ///
    /// `FailedPrecondition` when the parent has no leader, or the status of the
    /// call that failed, e.g. as the parent has a new term.
    pub async fn bootstrap(&self) -> Result<(), Status> {
        for child in 0..self.children.len() {
            self.reset(child).await?;
        }
        for child in 0..self.children.len() {
            for member in 0..self.cluster.len() {
                self.observe(child, member).await?;
            }
        }
        Ok(())
    }

    /// Fences the members of child `i` in the term of the parent, which the
    /// streams of its leader are of, and deletes what they hold: a split that
    /// started over left them entries of an earlier term. Picks the member that
    /// leads the child in the end, as Go's `fenceAndResetChild`.
    ///
    /// # Errors
    ///
    /// The status of the call that failed, or `Unavailable` when less than a
    /// majority is fenced.
    pub async fn reset(&self, i: usize) -> Result<(), Status> {
        let (term, child) = (self.parent.term(), &self.children[i].coordinator);
        if child.term() == term && child.leader().is_some() {
            return Ok(());
        }
        let options = NewTermOptions::default();
        let heads = child.calls.fence_ensemble(term, Some(&options)).await?;
        let leader = most_up_to_date(&heads, None);
        for (member, _) in heads {
            child.calls.delete_shard(member, term).await?;
            let options = Some(options.clone());
            child.calls.new_term(member, term, options).await?;
        }
        child.record(term, leader);
        Ok(())
    }

    /// Has server `member`, of child `i`, observe the leader of the parent, which
    /// may have it already, as Go's `addChildObservers`.
    ///
    /// # Errors
    ///
    /// As [`bootstrap`](Self::bootstrap).
    pub async fn observe(&self, i: usize, member: usize) -> Result<(), Status> {
        let child = &self.children[i];
        let (term, leader) = self.observed()?;
        let request = AddFollowerRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: self.parent.shard(),
            term,
            follower_name: self.cluster.internal_address(member).into(),
            follower_head_entry_id: MessageField::some(EntryId {
                term: -1,
                offset: -1,
                ..EntryId::default()
            }),
            observer: true,
            target_shard: Some(child.coordinator.shard()),
            split_hash_range: MessageField::some(hash_range(&child.range)),
            split_parent_hash_range: MessageField::some(hash_range(&(0..=u32::MAX))),
            follower_features: MessageField::some(FollowerFeatures {
                supported: child.coordinator.calls.negotiate_features().await,
                ..FollowerFeatures::default()
            }),
            ..AddFollowerRequest::default()
        };
        let added = self.parent.calls.call(leader, "AddFollower", &request);
        added.await.map(drop)
    }

    /// Waits until the leader of each child, and a majority of its members,
    /// applied what the parent committed.
    ///
    /// # Errors
    ///
    /// `Aborted` when the parent has a new term, the status that its leader failed
    /// with, or `Unavailable` when the children are behind after 10 minutes.
    pub async fn catch_up(&self) -> Result<(), Status> {
        let start = Instant::now();
        loop {
            let (_, leader) = self.observed()?;
            let committed = self.parent.status(leader).await?.commit_offset;
            if self.wait_applied(committed).await {
                return Ok(());
            }
            if start.elapsed() >= RETRY_LIMIT {
                return Err(behind());
            }
        }
    }

    /// Freezes the parent, and waits until the leader of each child, and a
    /// majority of its members, applied its last entry. The split is past the
    /// point of no return then: the parent has no leader any more.
    ///
    /// # Errors
    ///
    /// As [`catch_up`](Self::catch_up). The new term has ended the freeze.
    pub async fn cut_over(&self) -> Result<(), Status> {
        let (term, leader) = self.observed()?;
        let last = self.parent.calls.freeze_shard(leader, term).await?;
        let start = Instant::now();
        loop {
            let applied = self.wait_applied(last).await;
            self.observed()?;
            if applied {
                break;
            }
            if start.elapsed() >= RETRY_LIMIT {
                return Err(behind());
            }
        }
        self.parent.record(term + 1, None);
        Ok(())
    }

    /// Fences the parent, elects the leader of each child in a term of its own,
    /// and deletes the parent from every server, which it tries until each did.
    ///
    /// # Errors
    ///
    /// The status of the call that failed before the parent is deleted: it can be
    /// called again.
    pub async fn finalize(&self) -> Result<(), Status> {
        let parent = &self.parent.calls;
        parent.fence_ensemble(self.parent.term(), None).await?;
        for child in &self.children {
            child.coordinator.reelect().await?;
        }
        for i in 0..self.cluster.len() {
            retry(async || self.parent.delete(i).await).await;
        }
        Ok(())
    }

    /// The term and the leader of the parent, which the children that are
    /// [reset](Self::reset) observe.
    fn observed(&self) -> Result<(i64, usize), Status> {
        let term = self.parent.term();
        let mut children = self.children.iter().map(|child| &child.coordinator);
        if children.any(|child| child.leader().is_some() && child.term() != term) {
            return Err(Status::new(Code::Aborted, "the parent has a new term"));
        }
        let leader = self.parent.leader();
        let no_leader = || Status::new(Code::FailedPrecondition, "the parent has no leader");
        Ok((term, leader.ok_or_else(no_leader)?))
    }

    /// Waits for each child to apply the entries up to `offset`, up to a round, and
    /// returns whether they did.
    async fn wait_applied(&self, offset: i64) -> bool {
        let applied = async {
            for child in &self.children {
                retry(async || self.check_applied(&child.coordinator, offset).await).await;
            }
        };
        oxia_rt::timeout(CATCH_UP_ROUND, applied).await.is_ok()
    }

    /// Checks that the leader of `child`, and a majority of its members, applied
    /// the entries up to `offset`, as Go's `waitForChildCommitOffset`.
    async fn check_applied(&self, child: &Coordinator<'c>, offset: i64) -> Result<(), Status> {
        let leader = child.leader().ok_or_else(behind)?;
        if child.status(leader).await?.commit_offset < offset {
            return Err(behind());
        }
        let (mut applied, majority) = (1, self.cluster.len() / 2 + 1);
        for i in (0..self.cluster.len()).filter(|i| *i != leader) {
            if applied == majority {
                break;
            }
            let status = child.status(i).await;
            applied += usize::from(status.is_ok_and(|status| status.commit_offset >= offset));
        }
        if applied < majority {
            return Err(behind());
        }
        Ok(())
    }
}

impl std::fmt::Debug for Split<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let children: Vec<_> = self.children.iter().map(|c| &c.coordinator).collect();
        f.debug_struct("Split")
            .field("parent", &self.parent)
            .field("children", &children)
            .finish_non_exhaustive()
    }
}

fn behind() -> Status {
    Status::new(Code::Unavailable, "the child is behind the parent")
}

fn hash_range(range: &RangeInclusive<u32>) -> Int32HashRange {
    Int32HashRange {
        min_hash_inclusive: *range.start(),
        max_hash_inclusive: *range.end(),
        ..Int32HashRange::default()
    }
}
