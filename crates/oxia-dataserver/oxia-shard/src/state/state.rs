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

use std::time::{SystemTime, UNIX_EPOCH};

use oxia_async::{CancellationToken, Promise};
use oxia_db::{Database, DatabaseReader, Db, DbReader, INVALID_TERM};
use oxia_stream::{Replies, Requests};
use roble::Fs;

use crate::error::ShardError;
use crate::log::Log;
use crate::replication::ReplicationProvider;
use crate::state::CommitOffset;
use crate::state::fenced::{Fenced, check_new_term, fence, truncate_to_follow};
use crate::state::follower::{Follower, snapshot};
use crate::state::leader::{Leader, become_leader};
use crate::{FencedHead, Leadership, NewTermConfig, Role, Shard, SplitRange};

/// What a state of a shard has, and passes on to the next: its log, its database, and what is
/// committed. A state that writes to the log takes them apart: the log goes to its quorum, or to the
/// worker of a stream, which gives it back as the state ends.
pub(crate) type OpenFiles<F> = (Log, Db<F>, CommitOffset);

/// A stream of the leader of a shard: what it sends, and the replies to it.
#[derive(Debug)]
pub(crate) struct Stream {
    pub(crate) requests: Requests,
    pub(crate) replies: Replies,
}

/// What a change of a shard gives back: the shard in its next state, or as it was if it
/// refused the change, or none if its files are closed; and the answer to the call.
pub(crate) type Outcome<F, R, T> = (Option<ShardState<F, R>>, Result<T, ShardError>);

/// A shard whose files are open, in the role that it has in its term.
pub(crate) enum ShardState<F: Fs, R> {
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

/// Checks that `term`, of a call, is `current`, the one of the shard.
pub(super) fn check_term(term: i64, current: i64) -> Result<(), ShardError> {
    if term == current {
        Ok(())
    } else {
        Err(ShardError::TermInvalid { term, current })
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardState<F, R> {
    /// The shard of `files`, which are in no state yet: fenced in the term that its database
    /// recorded, or no member of it without one.
    pub(crate) fn new(shard: &Shard<F, R>, files: OpenFiles<F>) -> Self {
        let (log, db, _) = &files;
        if db.reader().term().number == INVALID_TERM {
            shard.become_not_member(log.reader().clone());
            ShardState::NotMember(files)
        } else {
            ShardState::Fenced(Fenced::new(shard, files))
        }
    }

    /// The shard on what is on disk, after a failure closed its files: it goes on with them, and still
    /// knows the commit offset that its leaders told it, `heard`. None if they don't open: the next call
    /// that opens the shard tries again.
    pub(crate) async fn recover(shard: &Shard<F, R>, heard: i64) -> Option<Self> {
        let (namespace, id) = (&shard.inner.namespace, shard.inner.id);
        tracing::warn!(namespace, shard = id, "Recovering database after a failure");
        let opened = shard.open_files(None).await;
        let opened = opened.inspect_err(|error| {
            tracing::error!(
                namespace,
                shard = id,
                %error,
                "Failed to recover database, the shard is closed until its next call"
            );
        });
        let (log, db, mut commit) = opened.ok()?;
        commit.hear(heard);
        Some(ShardState::new(shard, (log, db, commit)))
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
        check_term(term, self.term())
    }

    /// Checks that a stream or a snapshot of the leader of `term`, or of one that doesn't say it, is for
    /// the shard: one without a term takes any.
    pub(crate) fn check_stream_term(&self, term: i64) -> Result<(), ShardError> {
        if term == INVALID_TERM || self.term() == INVALID_TERM {
            return Ok(());
        }
        self.check_term(term)
    }

    /// The state doesn't take a change, and stays as it is.
    pub(crate) fn refuse<T>(self, error: ShardError) -> Outcome<F, R, T> {
        (Some(self), Err(error))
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
        shard: &Shard<F, R>,
        term: Option<i64>,
        config: Option<&NewTermConfig>,
    ) -> Outcome<F, R, FencedHead> {
        let current = self.term();
        // After the last term, it is one that the shard refuses
        let term = term.unwrap_or(current.wrapping_add(1));
        if let Err(error) = check_new_term(shard, current, term, config) {
            return self.refuse(error);
        }
        match self {
            // It left the fence of its term
            ShardState::Leader(_) if term == current => {
                let role = Role::Leader;
                self.refuse(ShardError::RoleInvalid { role })
            }
            _ => fence(shard, self.stop().await, term, config).await,
        }
    }

    /// Leads the shard in the term of `leadership`, once its followers agree.
    pub(crate) async fn become_leader(
        self,
        shard: &Shard<F, R>,
        ctx: &CancellationToken,
        leadership: &Leadership,
    ) -> Outcome<F, R, ()> {
        let (role, in_term) = (shard.role(), self.check_term(leadership.term));
        match self {
            ShardState::NotMember(_) | ShardState::Leader(_) => {
                self.refuse(ShardError::RoleInvalid { role })
            }
            ShardState::Fenced(_) | ShardState::Follower(_) => match in_term {
                Ok(()) => become_leader(ctx, shard, self.stop().await, leadership).await,
                Err(error) => self.refuse(error),
            },
        }
    }

    /// Drops the entries of the log after `head_offset`, the last one in common with the
    /// leader of `term`, and returns the offset of the last one left.
    pub(crate) async fn truncate(
        self,
        shard: &Shard<F, R>,
        term: i64,
        head_offset: i64,
    ) -> Outcome<F, R, i64> {
        let (role, in_term) = (shard.role(), self.check_term(term));
        match self {
            ShardState::NotMember(_) => self.refuse(ShardError::RoleInvalid { role }),
            ShardState::Follower(follower) => follower.truncate(shard, term, head_offset).await,
            // A leader steps down for another one of its term
            ShardState::Fenced(_) | ShardState::Leader(_) => match in_term {
                Ok(()) => truncate_to_follow(shard, self.stop().await, head_offset).await,
                Err(error) => self.refuse(error),
            },
        }
    }

    /// Takes the entries of `stream`, of the leader of `term`, or of one that doesn't say
    /// it. The promise is kept once the stream ends.
    pub(crate) async fn replicate(
        self,
        shard: &Shard<F, R>,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, Promise<Result<(), ShardError>>> {
        let in_term = self.check_stream_term(term);
        match self {
            // Its leader then sends it a snapshot
            ShardState::NotMember(_) => self.refuse(ShardError::NotMember),
            ShardState::Follower(follower) => follower.replicate(shard, term, split, stream).await,
            // A leader steps down, as above. The first entry of the stream makes it a follower
            ShardState::Fenced(_) | ShardState::Leader(_) => match in_term {
                Ok(()) => {
                    let follower = Follower::new(shard, self.stop().await, split);
                    let (follower, ended) = follower.follow(shard, stream).await;
                    (Some(ShardState::Follower(follower)), Ok(ended))
                }
                Err(error) => self.refuse(error),
            },
        }
    }

    /// Replaces the log and the database with the snapshot of `stream`, of the leader of
    /// `term`, or of one that doesn't say it.
    pub(crate) async fn install_snapshot(
        self,
        shard: &Shard<F, R>,
        ctx: &CancellationToken,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, ()> {
        let in_term = self.check_stream_term(term);
        match self {
            ShardState::NotMember(_) | ShardState::Fenced(_) => {
                snapshot::install(ctx, shard, self, term, split, stream).await
            }
            ShardState::Follower(follower) => {
                let installed = follower.install_snapshot(shard, ctx, term, split, stream);
                installed.await
            }
            // It is fenced while it waits for the first chunk, which may never come
            ShardState::Leader(_) => match in_term {
                Ok(()) => {
                    let fenced = ShardState::new(shard, self.stop().await);
                    snapshot::install(ctx, shard, fenced, term, split, stream).await
                }
                Err(error) => self.refuse(error),
            },
        }
    }

    /// Deletes the files of the shard, unless `term` is before its own. The change then ends the shard.
    pub(crate) async fn delete(self, shard: &Shard<F, R>, term: i64) -> Outcome<F, R, ()> {
        let current = self.term();
        if term < current {
            tracing::warn!(
                namespace = shard.inner.namespace,
                shard = shard.inner.id,
                term = current,
                new_term = term,
                "Invalid term when deleting shard"
            );
            return self.refuse(ShardError::TermInvalid { term, current });
        }
        tracing::info!(
            namespace = shard.inner.namespace,
            shard = shard.inner.id,
            term = current,
            "Deleting shard"
        );
        let (log, db, _) = self.stop().await;
        // They can take a while to go, and are no member any more: a coordinator that asks meanwhile, as
        // it adds this member again, would take them for the new one, caught up
        shard.become_closed();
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
    pub(crate) fn leader_in(
        &self,
        shard: &Shard<F, R>,
        term: i64,
    ) -> Result<&Leader<F, R>, ShardError> {
        if term < self.term() {
            self.check_term(term)?;
        }
        let ShardState::Leader(leader) = self else {
            let role = shard.role();
            return Err(ShardError::NotLeader { role });
        };
        self.check_term(term)?;
        Ok(leader)
    }
}

/// The time that is written into the entries and the records, in milliseconds.
pub(crate) fn now_millis() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| now.as_millis() as u64)
}
