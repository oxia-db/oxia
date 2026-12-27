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

//! The calls of the coordinator to a shard.

use std::rc::Rc;

use oxia_db::INVALID_TERM;
use roble::Fs;

use super::ShardHandle;
use super::message::ShardMessage;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::{FencedHead, Leadership, NewFollower, NewTermConfig, ShardStatus};

/// What the coordinator calls a shard with, whatever its role: it moves the shard between terms and
/// roles. The leader alone takes [`add_follower`](Self::add_follower),
/// [`remove_observer`](Self::remove_observer) and [`freeze`](Self::freeze).
pub trait ShardControl {
    /// Fences the shard in `term`, as Go's `NewTerm`: it stops leading or following the term
    /// before, records the term, with `config`, if the call has one, and returns where its log ends
    /// and its commit offset, for the election. Without a `term`, it is the one after the shard's,
    /// for a server that has no coordinator to number them.
    ///
    /// # Errors
    ///
    /// - [`ShardError::InvalidTerm`]: the term is before the shard's.
    /// - [`ShardError::InvalidStatus`]: the shard leads the term already.
    /// - [`ShardError::UnsupportedFeatures`]: the term pins features that this binary doesn't
    ///   support.
    /// - [`ShardError::Unavailable`]: the database didn't take the key sorting of the term, which
    ///   leaves it as it was, or the database or the log failed.
    /// - Those of the database and of the log, which the first call to a shard opens.
    async fn new_term(
        &self,
        namespace: &str,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError>;

    /// Leads the shard in the term of `leadership`, as Go's `BecomeLeader`: it attaches each of its
    /// followers, once it truncates the follower's log where it diverges from its own, commits the
    /// entries of its log, applies those that its database doesn't hold, and serves the clients
    /// from then on. The shard stays fenced on a failure. Dropped, it waits for the followers no
    /// longer, and ends, as Go's with the context of its call.
    ///
    /// # Errors
    ///
    /// - [`ShardError::InvalidStatus`]: the shard has no term, or leads it already.
    /// - [`ShardError::InvalidTerm`]: the term isn't the shard's, or a follower's head entry has a
    ///   later term than the leader's.
    /// - [`ShardError::FollowerAhead`]: a follower committed entries that the leader doesn't have.
    /// - [`ShardError::Rpc`]: the truncation of a follower failed.
    /// - [`ShardError::TooManyFollowers`]: the replication factor has no room for all of them.
    /// - [`ShardError::MissingFeatures`]: the database enabled features that the ensemble doesn't
    ///   support.
    /// - [`ShardError::Cancelled`]: a later term or a deletion came as it waited for its followers.
    /// - Those of the database and of the log, and of the entries that don't apply.
    async fn become_leader(
        &self,
        namespace: &str,
        leadership: Leadership,
    ) -> Result<(), ShardError>;

    /// Attaches `new_follower` to the shard, which leads its term, as Go's `AddFollower`: once the
    /// leader truncates the follower's log where it diverges from its own, it sends the follower
    /// the entries it misses. A follower already attached is left as it is.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    /// - [`ShardError::FollowerMissingFeatures`]: the follower doesn't support the features that
    ///   the shard requires.
    /// - [`ShardError::AllFollowersAttached`]: the replication factor has no room for another one.
    /// - [`ShardError::SplitFilterPending`]: the shard can't split yet.
    /// - Those of a follower that [`become_leader`](Self::become_leader) attaches.
    async fn add_follower(&self, new_follower: NewFollower) -> Result<(), ShardError>;

    /// Detaches from the shard, which leads `term`, the observer `follower` of `target_shard`, as
    /// Go's `RemoveObserver`. One not attached is left as it is.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`], and [`ShardError::InvalidTerm`]: the term isn't the shard's.
    async fn remove_observer(
        &self,
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError>;

    /// Freezes the writes of the shard, which leads `term`, or ends the freeze, as Go's `Freeze`. A
    /// frozen leader refuses them with [`ShardError::NotLeader`], so that the clients route them
    /// again, while its followers and observers still get its log. A new term ends the freeze.
    ///
    /// Returns the head offset. A freeze waits until the writes before it are durable, for this to
    /// be the last: a split has the children reach it before their parent is fenced.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`], and [`ShardError::InvalidTerm`]: the term isn't the shard's.
    async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, ShardError>;

    /// The status of the shard, as Go's `GetStatus`. While a change is under way, it is the one
    /// from before it, but that a leader that ends doesn't say that it leads.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotMember`]: the files of the shard aren't open.
    async fn get_status(&self) -> Result<ShardStatus, ShardError>;

    /// Deletes the shard in `term`, as Go's `DeleteShard`, with its log and its database. The
    /// caller then has the director [forget](crate::ShardDirector::remove) the shard.
    ///
    /// # Errors
    ///
    /// - [`ShardError::InvalidTerm`]: the term is before the shard's.
    /// - Those of the log and of the database. What is left opens again for the next call.
    async fn delete(&self, namespace: &str, term: i64) -> Result<(), ShardError>;
}

/// They are messages to the actor, but for the status, which doesn't wait for the changes.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardControl for ShardHandle<F, R> {
    async fn new_term(
        &self,
        namespace: &str,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError> {
        self.tell("NewTerm", term.unwrap_or(INVALID_TERM), |answer| {
            ShardMessage::NewTerm {
                namespace: namespace.to_owned(),
                term,
                config,
                answer,
            }
        })
        .await
    }

    async fn become_leader(
        &self,
        namespace: &str,
        leadership: Leadership,
    ) -> Result<(), ShardError> {
        self.tell("BecomeLeader", leadership.term, |answer| {
            ShardMessage::BecomeLeader {
                namespace: namespace.to_owned(),
                leadership,
                answer,
            }
        })
        .await
    }

    async fn add_follower(&self, new_follower: NewFollower) -> Result<(), ShardError> {
        self.tell("AddFollower", new_follower.term, |answer| {
            ShardMessage::AddFollower {
                new_follower,
                answer,
            }
        })
        .await
    }

    async fn remove_observer(
        &self,
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError> {
        self.tell("RemoveObserver", term, |answer| {
            ShardMessage::RemoveObserver {
                term,
                follower: follower.to_owned(),
                target_shard,
                answer,
            }
        })
        .await
    }

    async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, ShardError> {
        self.tell("FreezeShard", term, |answer| ShardMessage::Freeze {
            term,
            frozen,
            answer,
        })
        .await
    }

    /// As Go's follower, it doesn't wait for a change. A coordinator that takes over gives a member
    /// 3 s to say that it is in its place, and elects a leader otherwise, for which the shard would
    /// leave the install of a snapshot halfway.
    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        self.check_open()?;
        let mut status = self.published.status()?;
        if let Ok(replica) = self
            .published
            .ask_leader(|leader| Rc::clone(&leader.replica))
        {
            status.stats = Some(replica.stats().await);
        }
        Ok(status)
    }

    async fn delete(&self, namespace: &str, term: i64) -> Result<(), ShardError> {
        self.tell("DeleteShard", term, |answer| ShardMessage::Delete {
            namespace: namespace.to_owned(),
            term,
            answer,
        })
        .await
    }
}
