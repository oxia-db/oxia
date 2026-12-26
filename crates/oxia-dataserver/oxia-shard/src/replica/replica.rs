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

//! This member's copy of a shard.

use std::rc::Rc;

use oxia_async::{CancellationToken, Promise, Tasks, promise};
use oxia_db::{Change, Database, DatabaseReader, Db, DbReader, INVALID_OFFSET, Term, TermConfig};
use oxia_key::compare::Encoder;
use roble::Fs;

use super::log::ShardHooks;
use super::{Applying, ShardLog};
use crate::error::ShardError;
use crate::shard::ShardEnv;
use crate::{NewTermConfig, Role, SplitRange};

/// This member's copy of a shard, in its term: its log, its database, and the task that applies
/// the committed entries of the one to the other.
///
/// The database has one owner, which alone changes it: the task while it runs, the replica
/// otherwise. The parts of a role that work on the files have handles of their own: those that
/// write to the log have none on the database, and the others only read it.
///
/// The shard has one replica, which goes from one role to the next. The log and the database stay
/// open meanwhile: only a snapshot, or another sorting of the keys, replaces them.
pub(crate) struct Replica<F: Fs, R> {
    env: Rc<ShardEnv<F, R>>,
    /// The term that the database recorded.
    term: Term,
    log: ShardLog,
    owner: Owner<F>,
}

/// Who has the database of a replica.
enum Owner<F: Fs> {
    /// The replica: its task doesn't run, between two roles, or without a term, as nothing is
    /// committed then.
    Replica(Db<F>),
    /// The task of the replica, in the context of the role that [started](Replica::start) it.
    Task(Task<F>),
}

/// The task that applies, which has the database until it ends.
struct Task<F: Fs> {
    /// For everyone who reads the database meanwhile.
    reader: DbReader<F>,
    tasks: Tasks,
    /// The database, which the task gives back.
    db: Promise<Db<F>>,
}

impl<F: Fs> Owner<F> {
    /// The database, to change it. The task that has it, if one does, ends first.
    async fn db(&mut self) -> &mut Db<F> {
        loop {
            match *self {
                Owner::Replica(ref mut db) => return db,
                Owner::Task(ref mut task) => *self = Owner::Replica(task.end().await),
            }
        }
    }

    /// The database, as [`db`](Self::db) gives it.
    async fn into_db(self) -> Db<F> {
        match self {
            Owner::Replica(db) => db,
            Owner::Task(mut task) => task.end().await,
        }
    }
}

impl<F: Fs> Task<F> {
    /// Ends the task, after the entry that it applies, if it applies one, and returns the
    /// database. All else that it has goes with it: its handle on the log, its cursor, and the
    /// answers that it hasn't given, which fail.
    async fn end(&mut self) -> Db<F> {
        self.tasks.close().await;
        let db = (&mut self.db).await;
        db.expect("the task gives the database back as it ends")
    }
}

impl<F: Fs, R> Replica<F, R> {
    pub(crate) fn env(&self) -> &Rc<ShardEnv<F, R>> {
        &self.env
    }

    /// The term of the shard, whose number is [`INVALID_TERM`](oxia_db::INVALID_TERM) if it has
    /// none yet.
    pub(crate) fn term(&self) -> &Term {
        &self.term
    }

    pub(crate) fn log(&self) -> &ShardLog {
        &self.log
    }

    /// The database, for everyone who reads it.
    pub(crate) fn reader(&self) -> &DbReader<F> {
        match &self.owner {
            Owner::Replica(db) => db.reader(),
            Owner::Task(task) => &task.reader,
        }
    }

    /// Checks that `term`, of a call, is the one of the shard.
    pub(crate) fn check_term(&self, term: i64) -> Result<(), ShardError> {
        let current = self.term.number;
        if term == current {
            Ok(())
        } else {
            Err(ShardError::InvalidTerm { term, current })
        }
    }

    /// Publishes that the shard has `role`, which isn't the leader's, with this copy of it.
    pub(crate) fn publish(&self, role: Role) {
        let (term, log) = (self.term.number, self.log.clone());
        self.env.published.join(role, term, log);
    }
}

impl<F: Fs + 'static, R: 'static> Replica<F, R> {
    /// Opens the database of the shard, with the key sorting `key_sorting`, or with
    /// its own without one, then its log, whose recovery discards only the entries
    /// past those that the database applied.
    pub(crate) async fn open(
        env: Rc<ShardEnv<F, R>>,
        key_sorting: Option<Encoder>,
    ) -> Result<Self, ShardError> {
        let databases = &env.config.databases;
        let db = databases
            .open(&env.namespace, env.shard, key_sorting)
            .await?;
        let log = ShardLog::open(
            &env.config.log_config,
            &env.config.log_buffer,
            ShardHooks::new(&env.namespace, env.shard, db.reader().downgrade()),
            db.reader().applied_offset(),
        );
        match log.await {
            Ok(log) => Ok(Replica {
                env,
                term: db.reader().term(),
                log,
                owner: Owner::Replica(db),
            }),
            Err(error) => {
                let _ = db.close().await;
                Err(error)
            }
        }
    }

    /// Closes the log and the database, and opens them again with `key_sorting`, which
    /// converts the database. After a failure, the shard [recovers](Self::recover).
    pub(crate) async fn convert(self, key_sorting: Encoder) -> Result<Self, ShardError> {
        let env = Rc::clone(&self.env);
        self.close().await?;
        Replica::open(env, Some(key_sorting)).await
    }

    /// Opens the log and the database as they are on disk, after a failure closed them: the
    /// shard goes on with them. None if they don't open: the next call that opens the shard
    /// tries again.
    pub(crate) async fn recover(env: Rc<ShardEnv<F, R>>) -> Option<Self> {
        let (namespace, shard) = (env.namespace.clone(), env.shard);
        tracing::warn!(namespace, shard, "Recovering database after a failure");
        let opened = Replica::open(env, None).await;
        let opened = opened.inspect_err(|error| {
            tracing::error!(
                namespace,
                shard,
                %error,
                "Failed to recover database, the shard is closed until its next call"
            );
        });
        opened.ok()
    }

    /// Applies the entries of the log up to `offset`, which are committed, with `applying`, which
    /// is of this replica, and fails on the first that doesn't apply.
    pub(crate) async fn apply_up_to(
        &mut self,
        applying: &mut Applying<F, R>,
        offset: i64,
    ) -> Result<(), ShardError> {
        applying.apply_up_to(self.owner.db().await, offset).await
    }

    /// Starts the task, in the context `ctx` of a role. It has the database until the role
    /// [stops](Self::stop) it, and goes on with `applying`, which is of this replica: it applies
    /// the entries as they are committed. A task that still runs ends first.
    pub(crate) fn start(self, ctx: CancellationToken, applying: Applying<F, R>) -> Self {
        let reader = self.reader().clone();
        let Replica {
            env,
            term,
            log,
            owner,
        } = self;
        let tasks = Tasks::new(env.config.runtime.clone(), ctx);
        let (give_back, given_back) = promise();
        let ctx = tasks.ctx().clone();
        tasks.spawn(async move {
            let db = applying.run(owner.into_db().await, ctx).await;
            give_back.resolve(db);
        });
        let task = Task {
            reader,
            tasks,
            db: given_back,
        };
        Replica {
            env,
            term,
            log,
            owner: Owner::Task(task),
        }
    }

    /// Ends the task, if it runs, after the entry that it applies, if it applies one: the replica
    /// has the database again. The answers that the task hasn't given fail.
    pub(crate) async fn stop(&mut self) {
        self.owner.db().await;
    }

    /// Records `term`, with `config`: every member keeps its term across a restart, and
    /// never goes back to an earlier one.
    pub(crate) async fn record_term(
        &mut self,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Result<(), ShardError> {
        let config = TermConfig::of_new_term(config);
        let recorded = self.owner.db().await.write(Change::Term {
            term,
            config: &config,
            timestamp: self.env.now_millis(),
        });
        recorded.await?;
        self.term = Term {
            number: term,
            config,
        };
        Ok(())
    }

    /// Keeps the records of the split child of `range`: the database holds a snapshot of the parent.
    pub(crate) async fn split(&mut self, range: &SplitRange) -> Result<(), ShardError> {
        let split = self.owner.db().await.write(Change::Split {
            range,
            timestamp: self.env.now_millis(),
        });
        split.await?;
        Ok(())
    }

    /// Drops the entries of the log after `head_offset`, the last one that it has in common with
    /// the leader of `term`. Returns the offset of the last one left.
    ///
    /// # Errors
    ///
    /// - [`ShardError::InvalidTerm`]: the term isn't the shard's.
    /// - [`ShardError::TruncateBelowCommitOffset`]: that drops entries that the database
    ///   applied.
    /// - [`ShardError::Unavailable`]: the log failed, or refused to drop an entry that a
    ///   majority committed.
    pub(crate) async fn truncate(&self, term: i64, head_offset: i64) -> Result<i64, ShardError> {
        self.check_term(term)?;
        let commit_offset = self.log.offsets().applied_offset();
        if head_offset < commit_offset {
            return Err(ShardError::TruncateBelowCommitOffset {
                offset: head_offset,
                commit_offset,
            });
        }
        let last_offset = self.log.last_offset();
        if last_offset == INVALID_OFFSET {
            return Ok(INVALID_OFFSET);
        }
        let truncated = self.log.truncate(head_offset).await;
        if let Err(fanwal::Error::BelowCommit { commit }) = &truncated {
            tracing::error!(
                namespace = self.env.namespace,
                shard = self.env.shard,
                head_offset,
                commit,
                "Bug: the leader truncates entries that a quorum committed"
            );
        }
        truncated.map_err(|error| {
            ShardError::from(error).unavailable(format!(
                "failed to truncate wal. truncate-offset: {head_offset} - wal-last-offset: {last_offset}"
            ))
        })?;
        Ok(self.log.last_offset())
    }

    /// Closes the log, then the database, once every other handle on it is dropped, such as those
    /// of the reads in progress. Both close even when one fails to.
    pub(crate) async fn close(self) -> Result<(), ShardError> {
        let db = self.owner.into_db().await;
        let log = self.log.close().await;
        db.close().await?;
        log
    }

    /// Closes the log and the database, as [`close`](Self::close) does, and removes their files.
    pub(crate) async fn delete(self) -> Result<(), ShardError> {
        let db = self.owner.into_db().await;
        let log = self.log.delete(&self.env).await;
        db.delete().await?;
        log
    }

    /// Closes the log and the database, as [`close`](Self::close) does, and removes the files of
    /// the log: a snapshot takes their place. Those of the database stay until it does, for the
    /// shard to go on with if the install fails.
    ///
    /// # Errors
    ///
    /// [`ShardError::Unavailable`]: the log or the database failed.
    pub(crate) async fn delete_log(self) -> Result<(), ShardError> {
        let db = self.owner.into_db().await;
        let log = self.log.delete(&self.env).await;
        let db = db.close().await.map_err(ShardError::from);
        log.map_err(|error| error.unavailable("failed to delete WAL"))?;
        db.map_err(|error| error.unavailable("failed to close Database"))
    }
}

#[cfg(test)]
#[path = "../test/replica/replica.rs"]
pub(crate) mod tests;
