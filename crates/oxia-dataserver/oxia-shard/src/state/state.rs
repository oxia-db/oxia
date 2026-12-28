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
use std::rc::Rc;
use std::time::{SystemTime, UNIX_EPOCH};

use enum_dispatch::enum_dispatch;
use oxia_async::{CancellationToken, Promise};
use oxia_db::{Database, DatabaseReader, Db, DbReader, INVALID_TERM};
use oxia_key::compare::Encoder;
use oxia_stream::{Replies, Requests};
use roble::Fs;

use crate::error::ShardError;
use crate::log::{Log, LogReader, WatchedOffset};
use crate::replication::ReplicationProvider;
use crate::shard::{ShardInner, StatePlace};
use crate::state::CommitOffset;
use crate::state::fenced::{Fenced, check_new_term, fence};
use crate::state::follower::Follower;
use crate::state::follower::snapshot::{self, SnapshotStream};
use crate::state::leader::{Leader, Serving};
use crate::state::notmember::NotMember;
use crate::{FencedHead, Leadership, NewTermConfig, Role, Shard, ShardStatus, SplitRange};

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

/// What a state of a shard does with each change of the shard. It refuses one that it doesn't take, and stays
/// as it is: nothing waits before that, so nobody sees the state missing meanwhile.
#[enum_dispatch]
pub(crate) trait State<F: Fs + 'static, R: ReplicationProvider + 'static>:
    Sized + Into<ShardState<F, R>>
{
    /// The role of the shard, as the others see it.
    fn role(&self) -> Role;

    /// The database, for everyone who reads it.
    fn reader(&self) -> &DbReader<F>;

    /// The log, for everyone who reads it.
    fn log(&self) -> &LogReader;

    /// Ends the parts of the state, and gives back the files, which the next one goes on with.
    ///
    /// Nothing works on them then, but the reads in progress of the clients, which have the only
    /// other handles on the database: what the state appended to the log is durable, or dropped,
    /// and its apply ended between two entries.
    async fn stop(self) -> OpenFiles<F>;

    /// The term, which the database recorded, or [`INVALID_TERM`].
    fn term(&self) -> i64 {
        self.reader().term().number
    }

    /// The status of the shard, without the statistics of its database, which take a while.
    fn status(&self) -> ShardStatus {
        ShardStatus::of_member(self.role(), self.term(), self.log())
    }

    /// What the leader of the shard in `term` has, for a call of the coordinator that only a leader takes. A
    /// call of an earlier term is told so whatever the role of the shard: it isn't to be tried again.
    fn leader_in(&self, term: i64) -> Result<Rc<Serving<F, R>>, ShardError> {
        let (role, current) = (self.role(), self.term());
        if term < current {
            return Err(ShardError::TermInvalid { term, current });
        }
        Err(ShardError::NotLeader { role })
    }

    /// The state doesn't take a change, and stays as it is.
    fn refuse<T>(self, error: ShardError) -> Outcome<F, R, T> {
        (Some(self.into()), Err(error))
    }

    /// Fences the shard in `term`, with `config`, if the call has one, and returns where its log ends, for
    /// the election.
    async fn new_term(
        self,
        shard: &Shard<F, R>,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Outcome<F, R, FencedHead> {
        if let Err(error) = check_new_term(shard, self.term(), term, config) {
            return self.refuse(error);
        }
        fence(shard, self.stop().await, term, config).await
    }

    /// Leads the shard in the term of `leadership`, once its followers agree, for as long as `ctx` lasts.
    async fn become_leader(
        self,
        _shard: &Shard<F, R>,
        _ctx: &CancellationToken,
        _leadership: &Leadership,
    ) -> Outcome<F, R, ()> {
        let role = self.role();
        self.refuse(ShardError::RoleInvalid { role })
    }

    /// Drops the entries of the log after `head_offset`, the last one in common with the
    /// leader of `term`, and returns the offset of the last one left.
    async fn truncate(
        self,
        _shard: &Shard<F, R>,
        _term: i64,
        _head_offset: i64,
    ) -> Outcome<F, R, i64> {
        let role = self.role();
        self.refuse(ShardError::RoleInvalid { role })
    }

    /// Takes the entries of `stream`, of the leader of `term`, or of one that doesn't say
    /// it. The promise is kept once the stream ends.
    async fn replicate(
        self,
        shard: &Shard<F, R>,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, Promise<Result<(), ShardError>>>;

    /// Replaces the log and the database with the snapshot of `stream`, of the leader of
    /// `term`, or of one that doesn't say it.
    async fn install_snapshot(
        self,
        shard: &Shard<F, R>,
        term: i64,
        split: Option<SplitRange>,
        stream: SnapshotStream,
    ) -> Outcome<F, R, ()> {
        snapshot::install(shard, self.into(), term, split, stream).await
    }

    /// Deletes the files of the shard, unless `term` is before its own, and ends the shard.
    async fn delete(self, shard: &Shard<F, R>, term: i64) -> Outcome<F, R, ()> {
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
        shard.put(StatePlace::Closed);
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
}

/// A shard whose files are open, in the role that it has in its term.
#[enum_dispatch(State<F, R>)]
pub(crate) enum ShardState<F: Fs + 'static, R: ReplicationProvider + 'static> {
    NotMember(NotMember<F>),
    /// Its term has no leader yet, as far as this member knows.
    Fenced(Fenced<F>),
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

/// Checks that a stream or a snapshot of the leader of `term`, or of one that doesn't say it, is for the shard
/// of term `current`: one without a term takes any.
pub(super) fn check_stream_term(term: i64, current: i64) -> Result<(), ShardError> {
    if term == INVALID_TERM || current == INVALID_TERM {
        return Ok(());
    }
    check_term(term, current)
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardState<F, R> {
    /// The shard of `files`, which are in no state yet: fenced in the term that its database
    /// recorded, or no member of it without one.
    pub(crate) fn new(shard: &Shard<F, R>, files: OpenFiles<F>) -> Self {
        let (_, db, _) = &files;
        if db.reader().term().number == INVALID_TERM {
            NotMember { files }.into()
        } else {
            Fenced::new(shard, files).into()
        }
    }

    /// Opens the files of the shard, the database with `key_sorting` if it is new. The snapshots that are left of
    /// it go first: nothing has one while the files are closed, neither a leader that sends it nor an install.
    pub(crate) async fn open(
        shard: &Shard<F, R>,
        key_sorting: Option<Encoder>,
    ) -> Result<Self, ShardError> {
        let ShardInner {
            id,
            namespace,
            config,
            ..
        } = &*shard.inner;
        let removed = config.databases.remove_snapshots(*id).await;
        removed.map_err(ShardError::SnapshotRemovalFailed)?;
        let files = shard.open_files(key_sorting).await?;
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
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Shard<F, R> {
    /// Opens the files if they aren't open, the database with `key_sorting` if it is new, in a turn of its own.
    /// So a call that then waits for its turn knows the term of the shard as it comes, as in Go.
    ///
    /// # Errors
    ///
    /// Those of [`turn`](Self::turn), and of the files.
    pub(crate) async fn ensure_open(&self, key_sorting: Option<Encoder>) -> Result<(), ShardError> {
        if !matches!(&*self.inner.state.borrow(), StatePlace::Closed) {
            return Ok(());
        }
        let turn = self.turn().await?;
        let opened = self.run(turn, "Open", INVALID_TERM, async move |shard| {
            let is_closed = matches!(&*shard.inner.state.borrow(), StatePlace::Closed);
            if is_closed {
                let state = ShardState::open(shard, key_sorting).await?;
                shard.put(StatePlace::Open(state));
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
