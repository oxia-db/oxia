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

//! The calls of the coordinator and of the leaders of other servers, which move a shard
//! between terms and roles, and what a call asks of a shard in any role.

use std::path::Path;
use std::rc::Rc;

use oxia_db::{Checkpoint, DatabaseReader, DbReader};
use roble::Fs;

use super::call::Change;
use super::{ShardEnv, ShardHandle, ShardRole};
use crate::error::ShardError;
use crate::rpc::{ReplicationRpc, Replies, Requests, Stream};
use crate::{FencedHead, Leadership, NewFollower, NewTermConfig, ShardStatus, SplitRange};

/// A reader of the database of a shard, with the environment that names it.
type OpenDatabase<F, R> = (Rc<ShardEnv<F, R>>, DbReader<F>);

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardHandle<F, R> {
    /// Fences the shard in `term`, as Go's `NewTerm`: it stops leading or following the
    /// term before, records the term, with `config`, if the call has one, and returns where
    /// its log ends and its commit offset, for the election.
    ///
    /// An election needs it soon: a later term than the shard's goes ahead of the calls that wait,
    /// and the one under way ends if it waits for another server.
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
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError> {
        self.change(|answer| Change::NewTerm {
            namespace: namespace.to_owned(),
            term,
            config,
            answer,
        })
        .await
    }

    /// Leads the shard in the term of `leadership`, as Go's `BecomeLeader`: it attaches
    /// each of its followers, once it truncates the follower's log where it diverges from
    /// its own, commits the entries of its log, applies those that its database doesn't
    /// hold, and serves the clients from then on. The shard stays fenced on a failure.
    ///
    /// It waits for the followers no longer than its caller does: dropped, it ends, as Go's with
    /// the context of its call.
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
    /// - [`ShardError::Cancelled`]: a later term, or the deletion of the shard, came while the
    ///   leader waited for its followers.
    /// - Those of the database and of the log, and of the entries that don't apply.
    pub async fn become_leader(
        &self,
        namespace: &str,
        leadership: Leadership,
    ) -> Result<(), ShardError> {
        self.change(|answer| Change::BecomeLeader {
            namespace: namespace.to_owned(),
            leadership,
            answer,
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
        self.change(|answer| Change::Truncate {
            namespace: namespace.to_owned(),
            term,
            head_offset,
            answer,
        })
        .await
    }

    /// Serves the replication stream of the leader of the shard in `term`, or of a leader that
    /// doesn't send its term when it is -1, as Go's `AppendEntries`: the shard appends the
    /// entries that the leader sends, and acks them once durable, until the stream ends. A
    /// stream of the leader of the term replaces the one it opened before. A leader of the
    /// term steps down first.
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
        let replicated = self.change(|answer| Change::Replicate {
            namespace: namespace.to_owned(),
            term,
            split,
            stream: Stream { requests, replies },
            answer,
        });
        // The follower serves it, while the shard takes other calls
        let ended = replicated.await?;
        ended.await.unwrap_or(Err(ShardError::StreamEnded))
    }

    /// Installs the snapshot that the leader of `term` sends, as Go's `InstallSnapshot`: once
    /// its last chunk is there, it replaces the log and the database, answers the commit
    /// offset of the snapshot, and makes the shard a follower. Until then, an install that
    /// fails leaves the shard fenced with all that it had, and after that with the database
    /// that is on disk, whole. `split` is as for [`append_entries`](Self::append_entries).
    ///
    /// The next snapshot of the same leader takes its place: the leader gave up on this one.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the shard is closed.
    /// - [`ShardError::Replicating`]: a replication stream is open.
    /// - [`ShardError::InvalidTerm`]: the snapshot's term isn't the shard's.
    /// - [`ShardError::Unavailable`]: the stream, the log, the database, or the snapshot's
    ///   files failed, or a later term, the deletion of the shard or the next snapshot of the
    ///   leader came while the shard waited for a chunk.
    pub async fn install_snapshot(
        &self,
        namespace: &str,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<(), ShardError> {
        self.change(|answer| Change::InstallSnapshot {
            namespace: namespace.to_owned(),
            term,
            split,
            stream: Stream { requests, replies },
            answer,
        })
        .await
    }

    /// Attaches `new_follower` to the shard, which leads its term, as Go's `AddFollower`: once
    /// the leader truncates the follower's log where it diverges from its own, it sends the
    /// follower the entries it misses. A follower already attached is left as it is.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the shard is closed.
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
    /// - [`ShardError::Cancelled`]: a later term, or the deletion of the shard, came while the
    ///   leader waited for the follower.
    /// - Those of the log.
    pub async fn add_follower(&self, new_follower: NewFollower) -> Result<(), ShardError> {
        self.change(|answer| Change::AddFollower {
            new_follower,
            answer,
        })
        .await
    }

    /// Detaches from the shard, which leads `term`, the observer `follower` of
    /// `target_shard`, as Go's `RemoveObserver`. One not attached is left as it is.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`], [`ShardError::NotLeader`], and [`ShardError::InvalidTerm`]: the
    /// term isn't the shard's.
    pub async fn remove_observer(
        &self,
        term: i64,
        follower: &str,
        target_shard: i64,
    ) -> Result<(), ShardError> {
        self.change(|answer| Change::RemoveObserver {
            term,
            follower: follower.to_owned(),
            target_shard,
            answer,
        })
        .await
    }

    /// Sets the write-freeze of the shard, which leads `term`, to `frozen`, as Go's `Freeze`. A
    /// frozen leader refuses the new proposals, with [`ShardError::NotLeader`] so that the
    /// clients route their writes again, without fencing itself: its followers and observers
    /// still get its log, while its head stops advancing. A split freezes its parent so that
    /// the children reach its last entry before it is fenced. A new term clears it.
    ///
    /// It returns the head offset, which while frozen is the last offset that the children
    /// must reach: a freeze returns once the writes accepted before it are durable.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`], [`ShardError::NotLeader`], and [`ShardError::InvalidTerm`]: the
    /// term isn't the shard's.
    pub async fn freeze(&self, term: i64, frozen: bool) -> Result<i64, ShardError> {
        self.change(|answer| Change::Freeze {
            term,
            frozen,
            answer,
        })
        .await
    }

    /// The status of the shard, as Go's `GetStatus`. It doesn't wait for a change, as Go's
    /// follower: while one is under way, it is the status from before it, but that a leader that
    /// ends doesn't say that it leads. A coordinator that takes over gives a member 3 s to say that
    /// it is in its place, and elects a leader otherwise, for which the shard would leave the
    /// install of a snapshot halfway.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`], and [`ShardError::NotMember`]: the files of the shard aren't open.
    pub async fn get_status(&self) -> Result<ShardStatus, ShardError> {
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

    /// The offset of the last entry applied to the database, as Go's `CommitOffset`.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`], and [`ShardError::NotMember`]: no call opened the shard.
    pub async fn commit_offset(&self) -> Result<i64, ShardError> {
        self.look(|state| state.replica().log().offsets().applied_offset())
            .await
    }

    /// Takes a checkpoint of the database, for a backup, as Go's `Checkpoint`, whatever the
    /// role of the shard.
    ///
    /// # Errors
    ///
    /// Those of [`commit_offset`](Self::commit_offset), and of the database.
    pub async fn checkpoint(&self) -> Result<Checkpoint<F>, ShardError> {
        let (env, db) = self.database().await?;
        let snapshot = db.snapshot().await?;
        let generation = env.config.databases.generation(&env.namespace, env.shard);
        Ok(Checkpoint {
            snapshot,
            generation,
        })
    }

    /// Runs `f` with the directory of the database, as Go's `WithDatabase`. The shard goes on
    /// meanwhile, but doesn't close its database, nor put another in its place: it stays the one
    /// of the checkpoint of `generation`.
    ///
    /// # Errors
    ///
    /// Those of [`commit_offset`](Self::commit_offset), and [`ShardError::DatabaseReplaced`]: the
    /// database isn't the one of `generation` any more.
    pub async fn with_database<T>(
        &self,
        generation: u64,
        f: impl AsyncFnOnce(&Path) -> T,
    ) -> Result<T, ShardError> {
        let (env, db) = self.database().await?;
        let databases = &env.config.databases;
        if databases.generation(&env.namespace, env.shard) != generation {
            return Err(ShardError::DatabaseReplaced);
        }
        let used = f(&databases.dir(&env.namespace, env.shard)).await;
        drop(db);
        Ok(used)
    }

    /// A reader of the database of the shard, with its environment. The shard waits for it to be
    /// dropped before it closes the database, or replaces it.
    async fn database(&self) -> Result<OpenDatabase<F, R>, ShardError> {
        self.look(|state| {
            let replica = state.replica();
            (Rc::clone(replica.env()), replica.reader().clone())
        })
        .await
    }
}
