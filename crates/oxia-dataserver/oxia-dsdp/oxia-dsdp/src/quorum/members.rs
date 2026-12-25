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

use oxia_metrics::{KeyValue, SyncGauge, Unit, new_sync_gauge};
use oxia_proto::replication::Feature;
use roble::Fs;

use super::Quorum;
use crate::controller::term::{FollowerHead, Observer};
use crate::error::ShardError;
use crate::replica::{Downstream, Replica, Target, split_metadata};
use crate::rpc::rpc_provider::ReplicationRpc;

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
        shard: i64,
    },
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Quorum<F, R> {
    /// Attaches `follower`, once its log ends where it matches the one of the leader. One
    /// already attached is left as it is.
    ///
    /// # Errors
    ///
    /// - [`ShardError::InvalidTerm`]: its head entry has a later term than the leader's.
    /// - [`ShardError::FollowerAhead`]: it committed entries that the leader doesn't have.
    /// - [`ShardError::Rpc`]: its truncation failed.
    /// - [`ShardError::TooManyFollowers`]: the replication factor has no room for it.
    /// - Those of the log.
    pub(crate) async fn add_follower(&self, follower: &FollowerHead) -> Result<(), ShardError> {
        let member = Member::Follower(follower.name.clone());
        if self.downstreams.borrow().contains_key(&member) {
            return Ok(());
        }
        let env = &self.storage.env;
        let (name, head) = (&follower.name, &follower.head_entry_id);
        let agreed = self.agree(name, env.shard, head, follower.commit_offset);
        let ack_offset = agreed.await.inspect_err(|error| {
            tracing::warn!(
                namespace = env.namespace,
                shard = env.shard,
                follower = name,
                follower_head_term = head.term,
                follower_head_offset = head.offset,
                term = self.storage.term,
                %error,
                "Failed to truncate follower"
            );
        })?;
        let features = &self.storage.options.features;
        let advertise_commit = Feature::FEATURE_COMMIT_ADVERTISEMENT;
        let target = Target::Follower {
            voter: self.tally.join(ack_offset)?,
            advertise_commit: features
                .iter()
                .any(|f| f.as_known() == Some(advertise_commit)),
        };
        let gauge = ack_offset_gauge(
            "oxia_server_follower_ack_offset_count",
            env.shard,
            name.clone(),
        );
        self.attach(member, name, target, ack_offset, gauge);
        tracing::info!(
            namespace = env.namespace,
            shard = env.shard,
            term = self.storage.term,
            leader_election_head_term = self.election_head.term,
            leader_election_head_offset = self.election_head.offset,
            follower = name,
            follower_ack_offset = ack_offset,
            head_offset = self.head_offset(),
            "Added follower"
        );
        Ok(())
    }

    /// Whether the replication factor has no room for another follower.
    pub(crate) fn is_full(&self) -> bool {
        let downstreams = self.downstreams.borrow();
        let followers = downstreams
            .keys()
            .filter(|member| matches!(member, Member::Follower(_)))
            .count();
        // As Go's unsigned subtraction, a replication factor of 0 has room for any number
        followers >= self.tally.replication_factor().wrapping_sub(1) as usize
    }

    pub(crate) fn has_follower(&self, name: &str) -> bool {
        let member = Member::Follower(name.to_owned());
        self.downstreams.borrow().contains_key(&member)
    }

    /// Attaches `member`, which observes the shard for `observer`, once its log ends
    /// where it matches the one of the leader. One already attached is left as it is. It
    /// gets the entries in the term of the leader, which the coordinator fences a split
    /// child in.
    ///
    /// # Errors
    ///
    /// Those of [`add_follower`](Self::add_follower).
    pub(crate) async fn add_observer(
        &self,
        observer: &Observer,
        member: &FollowerHead,
    ) -> Result<(), ShardError> {
        let env = &self.storage.env;
        let (name, head) = (&member.name, &member.head_entry_id);
        let shard = observer.target_shard.unwrap_or(env.shard);
        let member = Member::Observer {
            name: name.clone(),
            shard,
        };
        if self.downstreams.borrow().contains_key(&member) {
            return Ok(());
        }
        // The commit offset of an observer is of the shard that it observes for, not of
        // the leader's
        let agreed = self.agree(name, shard, head, None);
        let ack_offset = agreed.await.inspect_err(|error| {
            tracing::error!(
                namespace = env.namespace,
                shard = env.shard,
                follower = name,
                follower_head_term = head.term,
                follower_head_offset = head.offset,
                term = self.storage.term,
                %error,
                "Failed to truncate observer follower"
            );
        })?;
        let target = Target::Observer {
            shard,
            split_metadata: split_metadata(
                observer.split_hash_range.as_ref(),
                observer.split_parent_hash_range.as_ref(),
            ),
        };
        let gauge = ack_offset_gauge(
            "oxia_server_observer_ack_offset_count",
            env.shard,
            format!("{name}:{shard}"),
        );
        self.attach(member, name, target, ack_offset, gauge);
        tracing::info!(
            namespace = env.namespace,
            shard = env.shard,
            term = self.storage.term,
            follower = name,
            follower_ack_offset = ack_offset,
            head_offset = self.head_offset(),
            "Added observer follower"
        );
        Ok(())
    }

    /// Detaches the observer `name` for `shard`. One not attached is left as it is.
    pub(crate) async fn remove_observer(&self, name: &str, shard: i64) {
        let member = Member::Observer {
            name: name.to_owned(),
            shard,
        };
        let observer = self.downstreams.borrow_mut().remove(&member);
        let Some(observer) = observer else { return };
        observer.close().await;
        tracing::info!(
            namespace = self.storage.env.namespace,
            shard = self.storage.env.shard,
            term = self.storage.term,
            observer = name,
            target_shard = shard,
            "Removed observer follower"
        );
    }

    fn attach(
        &self,
        member: Member,
        name: &str,
        target: Target,
        ack_offset: i64,
        gauge: SyncGauge,
    ) {
        let downstream = Downstream::new(
            self.tasks.ctx().child_token(),
            self.storage.clone(),
            name.to_owned(),
            target,
            ack_offset,
            gauge,
        );
        let downstream = Replica::Downstream(downstream);
        self.downstreams.borrow_mut().insert(member, downstream);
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
#[path = "../test/quorum/members.rs"]
mod tests;
