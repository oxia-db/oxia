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
//! | Call of term `t` | `NotMember` | `Fenced` | `Follower` | `Leader` |
//! |---|---|---|---|---|
//! | `new_term` | `Fenced` | `Fenced` | `Fenced` | `Fenced`, not for its own term |
//! | `become_leader` | refused | `Leader` | `Leader` | refused |
//! | `truncate` | refused | `Follower` | `Follower`, but not once it has something of its leader | `Follower` |
//! | `replicate` | refused: a snapshot first | `Follower` | the next stream | `Follower` |
//! | `install_snapshot` | `Follower` | `Follower` | `Follower`, but not while a stream is open | `Follower` |
//! | `add_follower`, `remove_observer`, `freeze` | refused | refused | refused | the same `Leader` |
//! | `delete` | gone | gone | gone | gone |
//!
//! Each needs `t` to be the term of the shard, but for `new_term`, which takes a later one too, and for
//! `delete`, which takes any that isn't earlier. A stream or a snapshot may say none. Where there is
//! more than one reason to refuse a change, the order is Go's, as each function below has it. A change
//! that fails leaves the shard fenced, or without its files, for the next one to open.

use std::io;
use std::time::{SystemTime, UNIX_EPOCH};

use oxia_async::{CancellationToken, Promise};
use oxia_db::{Database, DatabaseReader, Db, DbReader, INVALID_TERM};
use oxia_key::compare::Encoder;
use oxia_stream::{Replies, Requests};
use roble::Fs;

use crate::error::ShardError;
use crate::log::{Log, WatchedOffset};
use crate::replication::ReplicationProvider;
use crate::shard::ShardInner;
use crate::state::CommitOffset;
use crate::state::fenced::{Fenced, check_new_term, fence, truncate_to_follow};
use crate::state::follower::Follower;
use crate::state::follower::snapshot::{self, SnapshotStream};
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

    /// Opens the files of the shard, the database with `key_sorting` if it is new. The snapshots that a previous
    /// run left go first, unless the files opened in this one, which has its own.
    pub(crate) async fn open(
        shard: &Shard<F, R>,
        key_sorting: Option<Encoder>,
    ) -> Result<Self, ShardError> {
        let ShardInner {
            id,
            namespace,
            config,
            has_opened,
            ..
        } = &*shard.inner;
        if !has_opened.get() {
            let removed = config.databases.remove_snapshots(*id).await;
            removed.map_err(ShardError::SnapshotRemovalFailed)?;
        }
        let files = shard.open_files(key_sorting).await?;
        has_opened.set(true);
        let (_, db, commit) = &files;
        tracing::info!(
            namespace,
            shard = id,
            term = db.reader().term().number,
            commit_offset = commit.committed().get(),
            "Opened the shard"
        );
        Ok(ShardState::new(shard, files))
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
        term: i64,
        split: Option<SplitRange>,
        stream: SnapshotStream,
    ) -> Outcome<F, R, ()> {
        let in_term = self.check_stream_term(term);
        match self {
            ShardState::NotMember(_) | ShardState::Fenced(_) => {
                snapshot::install(shard, self, term, split, stream).await
            }
            ShardState::Follower(follower) => {
                let installed = follower.install_snapshot(shard, term, split, stream);
                installed.await
            }
            // It is fenced while it waits for the first chunk, which may never come
            ShardState::Leader(_) => match in_term {
                Ok(()) => {
                    let fenced = ShardState::new(shard, self.stop().await);
                    snapshot::install(shard, fenced, term, split, stream).await
                }
                Err(error) => self.refuse(error),
            },
        }
    }

    /// Deletes the files of the shard, unless `term` is before its own, and ends the shard.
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
        if deleted.is_ok() {
            shard.inner.tasks.ctx().cancel();
        }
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

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Shard<F, R> {
    /// Opens the files if they aren't open, the database with `key_sorting` if it is new, in a turn of its own.
    /// So a call that then waits for its turn knows the term of the shard as it comes, as in Go.
    ///
    /// # Errors
    ///
    /// Those of [`turn`](Self::turn), and of the files.
    pub(crate) async fn ensure_open(&self, key_sorting: Option<Encoder>) -> Result<(), ShardError> {
        if self.status().is_ok() {
            return Ok(());
        }
        let turn = self.turn().await?;
        let opened = self.run(turn, "Open", INVALID_TERM, async move |shard, place| {
            if place.is_none() {
                *place = Some(Box::new(ShardState::open(shard, key_sorting).await?));
            }
            Ok(())
        });
        opened.await
    }

    /// Opens the database of the shard, in its namespace, with the key sorting `key_sorting`, or with its
    /// own without one, then its log. They stay open from one state to the next: only a snapshot, or
    /// another key sorting, replaces them, and only a failure has them open again.
    ///
    /// The database opens first, and closes last: the log opens after the last entry that the database
    /// applied, so that its recovery discards only entries past that one, and has the database flushed
    /// before it trims.
    ///
    /// The two belong together, whenever the process dies: a snapshot that takes the place of the
    /// database makes the log void as it does, and the next open removes that one first.
    pub(crate) async fn open_files(
        &self,
        key_sorting: Option<Encoder>,
    ) -> Result<OpenFiles<F>, ShardError> {
        let ShardInner {
            id,
            namespace,
            config,
            ..
        } = &*self.inner;
        let (databases, log_config) = (&config.databases, &config.log_config);
        let remove_log = async || {
            tracing::info!(
                namespace,
                shard = id,
                "Removing the wal of the replaced database"
            );
            let removed = Log::remove(log_config, namespace, *id).await;
            removed.map_err(|error| error.change_failed("failed to delete WAL"))
        };
        let finished = databases.finish_install(namespace, *id, remove_log);
        finished.await?;
        let db = databases.open(namespace, *id, key_sorting).await?;
        let applied = WatchedOffset::at(db.reader().applied_offset());
        let commit = CommitOffset::at(applied.get());
        // Weak: the database closes once its last reader is dropped, and whoever still reads the log keeps
        // this with it
        let weak = db.reader().downgrade();
        // The database keeps no log of its own: a crash loses what its memtables hold, which it applies
        // again from this one. Once it has closed, it has nothing left to flush
        let flush = async move || match weak.upgrade() {
            Some(db) => db.flush().await.map_err(io::Error::other),
            None => Ok(()),
        };
        let log = Log::open(
            log_config,
            &config.log_buffer,
            namespace,
            *id,
            &applied,
            commit.committed(),
            flush,
        );
        match log.await {
            Ok(log) => {
                #[cfg(any(test, feature = "test-util"))]
                (self.inner.files).replace(Some((db.reader().downgrade(), log.reader().clone())));
                Ok((log, db, commit))
            }
            Err(error) => {
                let _ = db.close().await;
                Err(error)
            }
        }
    }
}

/// The time that is written into the entries and the records, in milliseconds.
pub(crate) fn now_millis() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| now.as_millis() as u64)
}
