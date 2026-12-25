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

//! The changes of the term and of the role of a shard, and what the coordinator asks of
//! its leader.

use std::path::Path;

use oxia_db::Checkpoint;
use oxia_dsapi::stream::{Replies, Requests};
use roble::Fs;

use super::ShardHandle;
use crate::error::ShardError;
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::shard::ShardRole;
use crate::shard::replica::Stream;
use crate::shard::term::{
    FencedHead, Leadership, NewFollower, ShardStatus, SplitRange, TermConfig,
};

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardHandle<F, R> {
    /// Fences the shard in `term`, as Go's `NewTerm`: it stops leading or following the
    /// term before, records the term, with the options of `config`, if the call has some,
    /// and returns where its log ends and its commit offset, for the election.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the shard is closed.
    /// - [`ShardError::InvalidTerm`]: the term is before the shard's.
    /// - [`ShardError::InvalidStatus`]: the shard leads the term already.
    /// - [`ShardError::UnsupportedFeatures`]: the term pins features that this binary
    ///   doesn't support.
    /// - [`ShardError::Unavailable`]: the database didn't take the key sorting of the term,
    ///   which leaves it as it was, or the database or the log failed.
    /// - Those of the open of the shard.
    pub async fn new_term(
        &self,
        namespace: &str,
        term: i64,
        config: Option<&TermConfig>,
    ) -> Result<FencedHead, ShardError> {
        let key_sorting = config.and_then(|config| config.key_sorting);
        self.change(namespace, key_sorting, async |shard| {
            shard.new_term(term, config).await
        })
        .await
    }

    /// Leads the shard in the term of `leadership`, as Go's `BecomeLeader`: it attaches
    /// each of its followers, once it truncates the follower's log where it diverges from
    /// its own, commits the entries of its log, applies those that its database doesn't
    /// hold, and serves the clients from then on. The shard stays fenced on a failure.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the shard is closed, or closed meanwhile.
    /// - [`ShardError::InvalidStatus`]: the shard has no term, or leads it already.
    /// - [`ShardError::InvalidTerm`]: the term isn't the shard's, or a follower's head entry
    ///   has a later term than the leader's.
    /// - [`ShardError::FollowerAhead`]: a follower committed entries that the leader doesn't
    ///   have.
    /// - [`ShardError::Rpc`]: the truncation of a follower failed.
    /// - [`ShardError::TooManyFollowers`]: `leadership` has more followers than its
    ///   replication factor has room for.
    /// - [`ShardError::MissingFeatures`]: the database enabled features that the ensemble
    ///   doesn't support.
    /// - [`ShardError::Cancelled`]: `cancelled` completed while the leader waited for its
    ///   followers to commit, as the context of Go's call.
    /// - Those of the database and of the log, and of the entries that don't apply.
    pub async fn become_leader(
        &self,
        namespace: &str,
        leadership: &Leadership,
        cancelled: impl Future<Output = ()>,
    ) -> Result<(), ShardError> {
        self.change(namespace, None, async |shard| {
            shard.become_leader(leadership, cancelled).await
        })
        .await
    }

    /// Truncates the log after `head_offset`, which the leader of `term` chose, as Go's
    /// `Truncate`, and makes the fenced shard a follower. Returns the offset of the last
    /// entry left. A leader of the term steps down first.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the shard is closed.
    /// - [`ShardError::Replicating`]: a replication stream is open.
    /// - [`ShardError::InvalidStatus`]: the shard isn't fenced.
    /// - [`ShardError::InvalidTerm`]: the term isn't the shard's.
    /// - [`ShardError::TruncateBelowCommitOffset`]: the head is before the entries applied
    ///   to the database.
    /// - [`ShardError::Unavailable`]: the log failed.
    pub async fn truncate(
        &self,
        namespace: &str,
        term: i64,
        head_offset: i64,
    ) -> Result<i64, ShardError> {
        self.change(namespace, None, async |shard| {
            shard.truncate(term, head_offset).await
        })
        .await
    }

    /// Serves the replication stream of the leader of `term`, or of a leader that doesn't
    /// send its term when it is -1, as Go's `AppendEntries`: the shard appends the entries
    /// that the leader sends, and acks them once durable, until the stream ends. A stream
    /// of the leader of the term replaces the one it opened before. A leader of the term
    /// steps down first.
    ///
    /// A stream of the parent of a split has the range of the child, `split`: the shard
    /// keeps what is in it of the entries that it applies, until its next term.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the shard is closed.
    /// - [`ShardError::NotMember`]: the shard has no term yet.
    /// - [`ShardError::InvalidTerm`]: the term isn't the shard's, or an entry's is not.
    /// - [`ShardError::Replicating`]: a leader without a term opens a stream while another
    ///   is open.
    /// - [`ShardError::InvalidNextOffset`]: an entry doesn't follow the last one.
    /// - [`ShardError::StreamEnded`]: the stream was replaced, or the shard got a new term
    ///   or closed, or the leader is gone.
    /// - Those of the log.
    pub async fn append_entries(
        &self,
        namespace: &str,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        let stream = Stream { requests, replies };
        let ended = self
            .change(namespace, None, async |shard| {
                shard.replicate(term, split, stream).await
            })
            .await?;
        // Served by the shard, which changes meanwhile
        ended.await.unwrap_or(Err(ShardError::StreamEnded))
    }

    /// Installs the snapshot that the leader of `term` sends, as Go's `InstallSnapshot`: it
    /// replaces the log and the database, answers the commit offset of the snapshot, and
    /// makes the shard a follower. If the install fails, the shard goes on with the
    /// database that is on disk: its own until the last chunk is there, whole. `split` is
    /// as for [`append_entries`](Self::append_entries).
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the shard is closed.
    /// - [`ShardError::Replicating`]: a replication stream is open.
    /// - [`ShardError::InvalidTerm`]: the snapshot's term isn't the shard's.
    /// - [`ShardError::Unavailable`]: the stream, the log, the database, or the snapshot's
    ///   files failed.
    pub async fn install_snapshot(
        &self,
        namespace: &str,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        let stream = Stream { requests, replies };
        self.change(namespace, None, async |shard| {
            shard.install_snapshot(term, split, stream).await
        })
        .await
    }

    /// Attaches `new_follower` to the shard that leads its term, as Go's `AddFollower`: once
    /// the leader truncates the follower's log where it diverges from its own, it sends the
    /// follower the entries it misses. A follower already attached is left as it is.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    /// - [`ShardError::InvalidTerm`]: the term isn't the shard's, or the follower's head
    ///   entry has a later term than the leader's.
    /// - [`ShardError::FollowerMissingFeatures`]: the follower doesn't support the features
    ///   that the shard requires.
    /// - [`ShardError::AllFollowersAttached`]: the replication factor has no room for
    ///   another follower.
    /// - [`ShardError::FollowerAhead`]: the follower committed entries that the leader
    ///   doesn't have.
    /// - [`ShardError::SplitFilterPending`]: the shard can't split yet.
    /// - [`ShardError::Rpc`]: the truncation of the follower failed.
    /// - Those of the log.
    pub async fn add_follower(&self, new_follower: &NewFollower) -> Result<(), ShardError> {
        let place = self.place.write().await;
        let leader = place.leader_in(new_follower.term)?;
        leader.add_follower(new_follower).await
    }

    /// Detaches the observer `follower` of `target_shard` in `term`, as Go's
    /// `RemoveObserver`. One not attached is left as it is.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`], and [`ShardError::InvalidTerm`]: the term isn't the
    /// shard's.
    pub async fn remove_observer(
        &self,
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError> {
        let place = self.place.write().await;
        let leader = place.leader_in(term)?;
        let quorum = leader.quorum();
        quorum.remove_observer(follower, target_shard).await;
        Ok(())
    }

    /// Sets the write-freeze of the shard in `term` to `frozen`, as Go's `Freeze`. A frozen
    /// leader refuses the new proposals, with [`ShardError::NotLeader`] so that the clients
    /// route their writes again, without fencing itself: its followers and observers still
    /// get its log, while its head stops advancing. A split freezes its parent so that the
    /// children reach its last entry before it is fenced. A new term clears it.
    ///
    /// It returns the head offset, which while frozen is the last offset that the children
    /// must reach: a freeze returns once the writes accepted before it are durable.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`], and [`ShardError::InvalidTerm`]: the term isn't the
    /// shard's.
    pub async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, ShardError> {
        let place = self.place.write().await;
        Ok(place.leader_in(term)?.freeze(frozen).await)
    }

    /// The status of the shard, as Go's `GetStatus`.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`], and [`ShardError::NotMember`]: no call opened the shard.
    pub async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        let place = self.place.read().await;
        Ok(place.shard()?.status().await)
    }

    /// The offset of the last entry applied to the database, as Go's `CommitOffset`.
    ///
    /// # Errors
    ///
    /// As [`get_status`](Self::get_status).
    pub async fn commit_offset(&self) -> Result<i64, ShardError> {
        let place = self.place.read().await;
        Ok(place.shard()?.storage().watches.applied_offset())
    }

    /// Takes a checkpoint of the database, for a backup, as Go's `Checkpoint`, whatever the
    /// role of the shard.
    ///
    /// # Errors
    ///
    /// As [`get_status`](Self::get_status), and those of the database.
    pub async fn checkpoint(&self) -> Result<Checkpoint<F>, ShardError> {
        let place = self.place.read().await;
        let storage = place.shard()?.storage();
        let snapshot = storage.sm.snapshot().await?;
        let factory = &self.shared.kv_factory;
        Ok(Checkpoint {
            snapshot,
            generation: factory.database_generation(&storage.env.namespace, self.shard()),
        })
    }

    /// Runs `f` with the directory of the database, as Go's `WithDatabase`: the shard
    /// doesn't change meanwhile, so the database stays the one of the checkpoint of
    /// `generation`.
    ///
    /// # Errors
    ///
    /// As [`get_status`](Self::get_status), and [`ShardError::DatabaseReplaced`]: the
    /// database isn't the one of `generation` any more.
    pub async fn with_database<T>(
        &self,
        generation: u64,
        f: impl AsyncFnOnce(&Path) -> T,
    ) -> Result<T, ShardError> {
        let place = self.place.read().await;
        let namespace = &place.shard()?.storage().env.namespace;
        let factory = &self.shared.kv_factory;
        if factory.database_generation(namespace, self.shard()) != generation {
            return Err(ShardError::DatabaseReplaced);
        }
        Ok(f(&factory.database_dir(namespace, self.shard())).await)
    }
}
