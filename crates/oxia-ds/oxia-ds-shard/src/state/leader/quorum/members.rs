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

//! The members that get the entries of a quorum: its followers, whose acks are votes,
//! and the observers of its shard, such as the members of a split child.

use std::cell::Cell;
use std::collections::btree_map::Entry;
use std::rc::Rc;

use buffa::EnumValue;
use oxia_async::{CancellationToken, Tasks};
use oxia_ds_db::{DatabaseReader, DbReader, INVALID_TERM};
use oxia_metrics::{KeyValue, SyncGauge, Unit, new_sync_gauge};
use oxia_proto::io::oxia::proto::v1::Int32HashRange;
use oxia_proto::replication::{EntryId, Feature};
use roble::Fs;

use super::Quorum;
use super::quorum::State;
use super::sender::{ReplicationSender, SnapshotMetrics, Target, split_metadata};
use super::votes::Voter;
use crate::error::ShardError;
use crate::transport::ReplicationProvider;

/// A follower of a new leader, with the head of its log when it was fenced.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FollowerHead {
    /// The name of the follower, its address.
    pub name: String,
    /// The last entry of its log.
    pub head_entry_id: EntryId,
    /// Its commit offset, if it reported one.
    pub commit_offset: Option<i64>,
}

/// A follower that joins the shard that leads its term.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct NewFollower {
    /// The term, which must be the shard's.
    pub term: i64,
    /// The follower, with the head of its log.
    pub head: FollowerHead,
    /// The features that the follower's binary supports, if the coordinator
    /// told them: the leader then refuses a follower without those that the
    /// shard requires.
    pub features_supported: Option<Vec<EnumValue<Feature>>>,
    /// The shard that the follower observes for, if it is an observer, which
    /// doesn't count for the quorum.
    pub observer: Option<Observer>,
}

/// What an observer, such as a member of a split child, observes for. Its
/// commit offset is that of the shard it observes for, which the leader
/// doesn't take.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Observer {
    /// The shard that the observer replicates into, or none for the leader's.
    pub target_shard: Option<i64>,
    /// The hash range that the observer keeps of the leader's records, for a
    /// split child.
    pub split_hash_range: Option<Int32HashRange>,
    /// The hash range of the shard that splits, which tells the observer the
    /// notifications that it delivers.
    pub split_parent_hash_range: Option<Int32HashRange>,
}

/// A member that gets the entries of a quorum. The quorum closes them in this order:
/// the followers by name, then the observers.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Member {
    /// A follower of the shard.
    Follower(String),
    /// A member that observes the shard for another one, or for itself. It can observe
    /// it for several.
    Observer {
        /// Its name.
        name: String,
        /// The shard that it observes for.
        target_shard: i64,
    },
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Quorum<F, R> {
    /// Attaches `follower`, once its log ends where it matches the one of the leader: it gets the
    /// entries, and a snapshot of `db`, the leader's, first if it needs one.
    /// One already attached is left as it is. It waits for the follower as long as `ctx` lasts.
    ///
    /// # Errors
    ///
    /// - [`ShardError::TermInvalid`]: its head entry has a later term than the leader's.
    /// - [`ShardError::FollowerAhead`]: it committed entries that the leader doesn't have.
    /// - [`ShardError::FollowerCallFailed`]: its truncation failed.
    /// - [`ShardError::Cancelled`]: `ctx` was cancelled before its answer.
    /// - [`ShardError::TooManyFollowers`]: the replication factor has no room for it.
    /// - [`ShardError::NotLeader`]: the term ended.
    /// - Those of the log.
    pub(crate) async fn add_follower(
        &self,
        ctx: &CancellationToken,
        follower: &FollowerHead,
        db: &DbReader<F>,
    ) -> Result<(), ShardError> {
        let shard = &self.shard;
        let (name, head) = (&follower.name, &follower.head_entry_id);
        let member = Member::Follower(name.clone());
        if self.state()?.senders.contains_key(&member) {
            return Ok(());
        }
        let agreed = self.agree(ctx, name, shard.inner.id, head, follower.commit_offset);
        let ack_offset = agreed.await.inspect_err(|error| {
            tracing::warn!(
                namespace = shard.inner.namespace,
                shard = shard.inner.id,
                follower = name,
                follower_head_term = head.term,
                follower_head_offset = head.offset,
                term = self.term,
                %error,
                "Failed to truncate follower"
            );
        })?;
        let features = db.term().config.features;
        let advertise_commit = Feature::FEATURE_COMMIT_ADVERTISEMENT;
        // A leader elected with an empty log has no entry in common with a follower that
        // has some: tailing the log, the follower would keep them
        let needs_snapshot = head.term != INVALID_TERM && self.leader_head.term == INVALID_TERM;
        let target = Target::Follower {
            advertise_commit: features
                .iter()
                .any(|f| f.as_known() == Some(advertise_commit)),
            needs_snapshot,
        };
        let gauge = ack_offset_gauge(
            "oxia_server_follower_ack_offset_count",
            shard.inner.id,
            name.clone(),
        );
        self.attach(member, name, target, ack_offset, gauge, db)?;
        tracing::info!(
            namespace = shard.inner.namespace,
            shard = shard.inner.id,
            term = self.term,
            leader_election_head_term = self.leader_head.term,
            leader_election_head_offset = self.leader_head.offset,
            follower = name,
            follower_ack_offset = ack_offset,
            head_offset = self.log.durable_offset(),
            "Added follower"
        );
        Ok(())
    }

    /// Whether the replication factor has room for the follower `name`, or the follower gets the
    /// entries already.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the term ended.
    pub(crate) async fn has_room_for(&self, name: &str) -> Result<bool, ShardError> {
        let state = self.state()?;
        let member = Member::Follower(name.to_owned());
        Ok(!state.votes.is_full() || state.senders.contains_key(&member))
    }

    /// Attaches `member`, which observes the shard for `observer`, once its log ends
    /// where it matches the one of the leader. One already attached is left as it is. It
    /// gets the entries in the term of the leader, which the coordinator fences a split
    /// child in, or a snapshot of `db`, the leader's, first, as a follower does.
    ///
    /// # Errors
    ///
    /// Those of [`add_follower`](Self::add_follower).
    pub(crate) async fn add_observer(
        &self,
        ctx: &CancellationToken,
        observer: &Observer,
        member: &FollowerHead,
        db: &DbReader<F>,
    ) -> Result<(), ShardError> {
        let shard = &self.shard;
        let (name, head) = (&member.name, &member.head_entry_id);
        let target_shard = observer.target_shard.unwrap_or(shard.inner.id);
        let member = Member::Observer {
            name: name.clone(),
            target_shard,
        };
        if self.state()?.senders.contains_key(&member) {
            return Ok(());
        }
        // The commit offset of an observer is of the shard that it observes for, not of
        // the leader's
        let agreed = self.agree(ctx, name, target_shard, head, None);
        let ack_offset = agreed.await.inspect_err(|error| {
            tracing::error!(
                namespace = shard.inner.namespace,
                shard = shard.inner.id,
                follower = name,
                follower_head_term = head.term,
                follower_head_offset = head.offset,
                term = self.term,
                %error,
                "Failed to truncate observer follower"
            );
        })?;
        let target = Target::Observer {
            split_metadata: split_metadata(
                observer.split_hash_range.as_ref(),
                observer.split_parent_hash_range.as_ref(),
            ),
        };
        let gauge = ack_offset_gauge(
            "oxia_server_observer_ack_offset_count",
            shard.inner.id,
            format!("{name}:{target_shard}"),
        );
        self.attach(member, name, target, ack_offset, gauge, db)?;
        tracing::info!(
            namespace = shard.inner.namespace,
            shard = shard.inner.id,
            term = self.term,
            follower = name,
            follower_ack_offset = ack_offset,
            head_offset = self.log.durable_offset(),
            "Added observer follower"
        );
        Ok(())
    }

    /// Detaches the observer `name` for `target_shard`. One not attached is left as it is.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the term ended.
    pub(crate) async fn remove_observer(
        &self,
        name: &str,
        target_shard: i64,
    ) -> Result<(), ShardError> {
        let member = Member::Observer {
            name: name.to_owned(),
            target_shard,
        };
        let detached = self.state()?.senders.remove(&member);
        let Some(observer) = detached else {
            return Ok(());
        };
        observer.close().await;
        tracing::info!(
            namespace = self.shard.inner.namespace,
            shard = self.shard.inner.id,
            term = self.term,
            observer = name,
            target_shard,
            "Removed observer follower"
        );
        Ok(())
    }

    /// Sends the entries to `member`, called `name`, whose log now ends at `ack_offset`, where it
    /// matches the one of the leader. One that got them meanwhile is left as it is: a follower has
    /// one vote. The acks of a follower are votes from now on.
    fn attach(
        &self,
        member: Member,
        name: &str,
        target: Target,
        ack_offset: i64,
        gauge: SyncGauge,
        db: &DbReader<F>,
    ) -> Result<(), ShardError> {
        let mut state = self.state()?;
        let State { votes, senders, .. } = &mut *state;
        let Entry::Vacant(place) = senders.entry(member) else {
            return Ok(());
        };
        let voter = match place.key() {
            Member::Follower(_) => {
                let slot = votes.join(ack_offset)?;
                Some(Voter::new(slot, Rc::clone(&self.state)))
            }
            Member::Observer { .. } => None,
        };
        let shard = &self.shard;
        let (namespace, is_observer) = (&shard.inner.namespace, target.is_observer());
        let target_shard = match place.key() {
            Member::Follower(_) => shard.inner.id,
            Member::Observer { target_shard, .. } => *target_shard,
        };
        gauge.record(ack_offset);
        let tasks = Tasks::new(self.tasks.ctx().child_token());
        let sender = ReplicationSender {
            ctx: tasks.ctx().clone(),
            shard: shard.clone(),
            term: self.term,
            log: self.log.clone(),
            committed: self.committed.clone(),
            db: db.clone(),
            member: name.to_owned(),
            target,
            voter,
            target_shard,
            ack_offset: Cell::new(ack_offset),
            ack_offset_gauge: gauge,
            acknowledged: Cell::default(),
            metrics: SnapshotMetrics::new(is_observer, namespace, target_shard, name),
        };
        tasks.spawn(sender.run());
        place.insert(tasks);
        state.count();
        Ok(())
    }
}

fn ack_offset_gauge(name: &'static str, shard: i64, follower: String) -> SyncGauge {
    let labels = [
        KeyValue::new("shard", shard),
        KeyValue::new("follower", follower),
    ];
    new_sync_gauge(name, "", Unit::NONE, &labels)
}

#[cfg(test)]
#[path = "../../../test/state/leader/quorum/members.rs"]
mod tests;
