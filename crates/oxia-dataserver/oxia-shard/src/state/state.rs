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

//! The state of a shard, and what each change does to it.
//!
//! | Change of term `t` | `NotMember` | `Fenced` | `Follower` | `Leader` |
//! |---|---|---|---|---|
//! | `NewTerm` | `Fenced` | `Fenced` | `Fenced` | `Fenced`, not for its own term |
//! | `BecomeLeader` | refused | `Leader` | `Leader` | refused |
//! | `Truncate` | refused | `Follower` | `Follower`, but not once it has something of its leader | `Follower` |
//! | `Replicate` | refused: a snapshot first | `Follower` | the next stream | `Follower` |
//! | `InstallSnapshot` | `Follower` | `Follower` | `Follower`, but not while a stream is open | `Follower` |
//! | `AddFollower`, `RemoveObserver`, `Freeze` | refused | refused | refused | the same `Leader` |
//! | `Delete` | gone | gone | gone | gone |
//!
//! Each needs `t` to be the term of the shard, but for `NewTerm`, which takes a later one too, and for
//! `Delete`, which takes any that isn't earlier. A stream or a snapshot may say none. Where there is
//! more than one reason to refuse a change, the order is Go's, as each function below has it. A change
//! that fails leaves the shard fenced, or without its files, for the next one to open.

use std::rc::Rc;

use oxia_async::{CancellationToken, Promise};
use oxia_db::{Database, DatabaseReader, DbReader, INVALID_TERM};
use roble::Fs;

use crate::change::Stream;
use crate::context::ShardContext;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::fenced::{Fenced, check_new_term, fence, truncate};
use crate::state::follower::{Follower, snapshot};
use crate::state::leader::{Leader, become_leader};
use crate::storage::OpenFiles;
use crate::{FencedHead, Leadership, NewTermConfig, Role, SplitRange};

/// What a change of a shard gives back: the shard in its next state, or as it was if it
/// refused the change, or none if its files are closed; and the answer to the call.
pub(crate) type Outcome<F, R, T> = (Option<ShardState<F, R>>, Result<T, ShardError>);

/// A shard whose files are open, in the role that it has in its term.
pub(crate) enum ShardState<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// It has no term yet: a leader called this member before the coordinator did, or the member lost
    /// its files. Nothing works on them.
    NotMember(OpenFiles<F>),
    /// Its term has no leader yet, as far as this member knows.
    Fenced(Fenced<F, R>),
    /// It takes the entries of the leader of its term.
    Follower(Follower<F>),
    /// It leads its term.
    Leader(Leader<F, R>),
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardState<F, R> {
    /// The shard of `files`, which has no role: fenced in the term that its database recorded, or no
    /// member of it without one.
    pub(crate) fn new(shard_ctx: &Rc<ShardContext<F, R>>, files: OpenFiles<F>) -> Self {
        let (log, db, _) = &files;
        if db.reader().term().number == INVALID_TERM {
            shard_ctx.become_not_member(log.reader().clone());
            ShardState::NotMember(files)
        } else {
            ShardState::Fenced(Fenced::new(shard_ctx, files))
        }
    }

    /// The database, for everyone who reads it.
    pub(crate) fn reader(&self) -> &DbReader<F> {
        match self {
            ShardState::NotMember((_, db, _)) => db.reader(),
            ShardState::Fenced(fenced) => &fenced.worker.reader,
            ShardState::Follower(follower) => follower.reader(),
            ShardState::Leader(leader) => &leader.worker.reader,
        }
    }

    /// The term, which the database recorded, or [`INVALID_TERM`].
    pub(crate) fn term(&self) -> i64 {
        self.reader().term().number
    }

    /// Checks that `term`, of a call, is the one of the shard.
    pub(crate) fn check_term(&self, term: i64) -> Result<(), ShardError> {
        let current = self.term();
        if term != current {
            return Err(ShardError::TermInvalid { term, current });
        }
        Ok(())
    }

    /// Ends the parts of the state, and gives back the files, which the next one goes on with.
    ///
    /// Nothing works on them then, but the reads in progress of the clients, which have the only
    /// other handles on the database: what the state appended to the log is durable, or dropped,
    /// and its apply ended between two entries.
    pub(crate) async fn stop(self) -> OpenFiles<F> {
        match self {
            ShardState::NotMember(files) => files,
            ShardState::Fenced(fenced) => fenced.stop().await,
            ShardState::Follower(follower) => follower.stop().await,
            ShardState::Leader(leader) => leader.stop().await,
        }
    }

    /// Fences the shard in `term`, or in the next one without, with `config`, if the call has one, and
    /// returns where its log ends, for the election.
    pub(crate) async fn new_term(
        self,
        shard_ctx: &Rc<ShardContext<F, R>>,
        term: Option<i64>,
        config: Option<&NewTermConfig>,
    ) -> Outcome<F, R, FencedHead> {
        let current = self.term();
        // After the last term, it is one that the shard refuses
        let term = term.unwrap_or(current.wrapping_add(1));
        if let Err(error) = check_new_term(shard_ctx, current, term, config) {
            return (Some(self), Err(error));
        }
        match self {
            // It left the fence of its term
            ShardState::Leader(_) if term == current => {
                let role = Role::Leader;
                (Some(self), Err(ShardError::RoleInvalid { role }))
            }
            _ => fence(shard_ctx, self.stop().await, term, config).await,
        }
    }

    /// Leads the shard in the term of `leadership`, once its followers agree.
    pub(crate) async fn become_leader(
        self,
        shard_ctx: &Rc<ShardContext<F, R>>,
        ctx: &CancellationToken,
        leadership: &Leadership,
    ) -> Outcome<F, R, ()> {
        match self {
            ShardState::NotMember(_) | ShardState::Leader(_) => {
                let role = shard_ctx.role();
                (Some(self), Err(ShardError::RoleInvalid { role }))
            }
            ShardState::Fenced(_) | ShardState::Follower(_) => {
                if let Err(error) = self.check_term(leadership.term) {
                    return (Some(self), Err(error));
                }
                become_leader(ctx, shard_ctx, self.stop().await, leadership).await
            }
        }
    }

    /// Drops the entries of the log after `head_offset`, the last one in common with the
    /// leader of `term`, and returns the offset of the last one left.
    pub(crate) async fn truncate(
        self,
        shard_ctx: &Rc<ShardContext<F, R>>,
        term: i64,
        head_offset: i64,
    ) -> Outcome<F, R, i64> {
        let role = shard_ctx.role();
        let split = match &self {
            ShardState::NotMember(_) => return (Some(self), Err(ShardError::RoleInvalid { role })),
            // A leader steps down for another one of its term
            ShardState::Fenced(_) | ShardState::Leader(_) => None,
            ShardState::Follower(follower) => {
                if follower.is_streaming() {
                    return (Some(self), Err(ShardError::StreamAlreadyOpen));
                }
                // It has something of its leader already
                if role == Role::Follower {
                    return (Some(self), Err(ShardError::RoleInvalid { role }));
                }
                Some(follower.split.clone())
            }
        };
        if let Err(error) = self.check_term(term) {
            return (Some(self), Err(error));
        }
        let mut files = self.stop().await;
        let truncated = truncate(&mut files.0, shard_ctx, head_offset).await;
        // Refused, it is what it was, but for a leader
        if truncated.is_err() && split.is_none() {
            return (Some(ShardState::new(shard_ctx, files)), truncated);
        }
        let follower = Follower::new(shard_ctx, files, split.flatten());
        if truncated.is_ok() {
            shard_ctx.become_follower();
        }
        (Some(ShardState::Follower(follower)), truncated)
    }

    /// Takes the entries of `stream`, of the leader of `term`, or of one that doesn't say
    /// it. The promise is kept once the stream ends.
    pub(crate) async fn replicate(
        self,
        shard_ctx: &Rc<ShardContext<F, R>>,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, Promise<Result<(), ShardError>>> {
        let is_streaming = match &self {
            // Its leader then sends it a snapshot
            ShardState::NotMember(_) => return (Some(self), Err(ShardError::NotMember)),
            ShardState::Fenced(_) | ShardState::Leader(_) => false,
            ShardState::Follower(follower) => follower.is_streaming(),
        };
        // It may be of an earlier leader than the one whose stream is open
        if term == INVALID_TERM && is_streaming {
            return (Some(self), Err(ShardError::StreamAlreadyOpen));
        }
        if term != INVALID_TERM
            && let Err(error) = self.check_term(term)
        {
            return (Some(self), Err(error));
        }
        if is_streaming {
            tracing::warn!(
                namespace = shard_ctx.namespace(),
                shard = shard_ctx.id,
                term,
                "Replacing the replication stream of the leader"
            );
        }
        let follower = match self {
            // One that names no range keeps the one before. `follow` ends the stream that is open
            ShardState::Follower(follower) if split.is_none() || split == follower.split => {
                follower
            }
            _ => {
                // Once its stream has ended, whose first entry makes it a follower
                let files = self.stop().await;
                let role = shard_ctx.role();
                let follower = Follower::new(shard_ctx, files, split);
                if role == Role::Follower {
                    shard_ctx.become_follower();
                }
                follower
            }
        };
        let (follower, ended) = follower.follow(shard_ctx, stream).await;
        (Some(ShardState::Follower(follower)), Ok(ended))
    }

    /// Replaces the log and the database with the snapshot of `stream`, of the leader of
    /// `term`, or of one that doesn't say it.
    pub(crate) async fn install_snapshot(
        self,
        shard_ctx: &Rc<ShardContext<F, R>>,
        ctx: &CancellationToken,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, ()> {
        let (state, split) = match self {
            ShardState::NotMember(_) | ShardState::Fenced(_) => (self, split),
            ShardState::Follower(ref follower) => {
                if follower.is_streaming() {
                    return (Some(self), Err(ShardError::StreamAlreadyOpen));
                }
                let split = split.or_else(|| follower.split.clone());
                (self, split)
            }
            // It is fenced while it waits for the first chunk, which may never come
            ShardState::Leader(_) => {
                if term != INVALID_TERM
                    && let Err(error) = self.check_term(term)
                {
                    return (Some(self), Err(error));
                }
                (ShardState::new(shard_ctx, self.stop().await), split)
            }
        };
        snapshot::install(ctx, shard_ctx, state, term, split, stream).await
    }

    /// Deletes the files of the shard, unless `term` is before its own. The event loop then ends the
    /// shard.
    pub(super) async fn delete(
        self,
        shard_ctx: &Rc<ShardContext<F, R>>,
        namespace: &str,
        term: i64,
    ) -> Outcome<F, R, ()> {
        let current = self.term();
        if term < current {
            tracing::warn!(
                namespace,
                shard = shard_ctx.id,
                term = current,
                new_term = term,
                "Invalid term when deleting shard"
            );
            return (Some(self), Err(ShardError::TermInvalid { term, current }));
        }
        tracing::info!(
            namespace,
            shard = shard_ctx.id,
            term = current,
            "Deleting shard"
        );
        let (log, db, _) = self.stop().await;
        // They can take a while to go, and are no member any more: a coordinator that asks meanwhile, as
        // it adds this member again, would take them for the new one, caught up
        shard_ctx.become_closed();
        let deleted = async {
            // The log goes first, once the readers of the database have ended, and the database even if
            // the log doesn't
            let log = log.delete().await;
            db.delete().await?;
            log
        };
        let deleted = deleted.await;
        let deleted = deleted.map_err(|error| error.change_failed("delete shard failed"));
        (None, deleted)
    }

    /// The leader of the shard in `term`, for a call of the coordinator. A call of an earlier term is
    /// told so whatever the role of the shard: it isn't to be tried again.
    pub(super) fn leader_in(
        &self,
        shard_ctx: &ShardContext<F, R>,
        term: i64,
    ) -> Result<&Leader<F, R>, ShardError> {
        if term < self.term() {
            self.check_term(term)?;
        }
        let ShardState::Leader(leader) = self else {
            let role = shard_ctx.role();
            return Err(ShardError::NotLeader { role });
        };
        self.check_term(term)?;
        Ok(leader)
    }
}
