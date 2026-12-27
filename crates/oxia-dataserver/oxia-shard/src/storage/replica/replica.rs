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
use oxia_db::{Database, DatabaseReader, Db, DbReader, Term, TermConfig};
use roble::Fs;

use super::Applying;
use crate::env::ShardEnv;
use crate::error::ShardError;
use crate::storage::log::{LogReader, WatchedOffset};
use crate::{NewTermConfig, Role};

/// This member's copy of a shard, in its term: its database, and the task that applies the
/// committed entries of the log to it.
///
/// The database has one owner, which alone changes it: the task while it runs, the replica
/// otherwise. The other parts of a role only read it.
///
/// The shard has one replica, which goes from one role to the next, with the log
/// ([storage](crate::storage)).
pub(crate) struct Replica<F: Fs, R> {
    env: Rc<ShardEnv<F, R>>,
    /// The term that the database recorded.
    term: Term,
    /// What it applies.
    log: LogReader,
    /// How far: the log trims up to there.
    applied: WatchedOffset,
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
    /// database. All else that it has goes with it: its cursor on the log, and the answers that it
    /// hasn't given, which fail.
    async fn end(&mut self) -> Db<F> {
        self.tasks.close().await;
        let db = (&mut self.db).await;
        db.expect("the task that had the database panicked")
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

    /// The log, for everyone who reads it.
    pub(crate) fn log(&self) -> &LogReader {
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
        #[cfg(any(test, feature = "test-util"))]
        let _ =
            (self.env.published.replica).replace(Some((self.reader().downgrade(), log.clone())));
        self.env.published.join(role, term, log);
    }
}

impl<F: Fs + 'static, R: 'static> Replica<F, R> {
    /// The copy of the shard of `env` that `db` holds, which `log` is applied to. It moves
    /// `applied`, which the log watches.
    pub(crate) fn new(
        env: Rc<ShardEnv<F, R>>,
        log: LogReader,
        db: Db<F>,
        applied: WatchedOffset,
    ) -> Self {
        Replica {
            env,
            term: db.reader().term(),
            log,
            applied,
            owner: Owner::Replica(db),
        }
    }

    /// The applied offset, for the [`Applying`] of this replica, which moves it.
    pub(super) fn applied(&self) -> &WatchedOffset {
        &self.applied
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
    /// the entries as they are committed, and trims the old notifications. A task that still runs
    /// ends first.
    ///
    /// The replica isn't made with its task: it goes from one role to the next, each of which has its
    /// own, and a new leader applies its log with `applying` before the task goes on with it.
    pub(crate) fn start(self, ctx: CancellationToken, applying: Applying<F, R>) -> Self {
        let reader = self.reader().clone();
        let Replica {
            env,
            term,
            log,
            applied,
            owner,
        } = self;
        let tasks = Tasks::new(ctx);
        let (give_back, given_back) = promise();
        let ctx = tasks.ctx().clone();
        tasks.spawn(async move {
            let db = applying.run_event_loop(ctx, owner.into_db().await).await;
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
            applied,
            owner: Owner::Task(task),
        }
    }

    /// Ends the task, if it runs, after the entry that it applies, if it applies one: the replica
    /// has the database again. The answers that the task hasn't given fail.
    pub(crate) async fn stop(&mut self) {
        self.owner.db().await;
    }

    /// Fences the shard in `term`, with `config`: every member keeps its term across a restart, and
    /// never goes back to an earlier one.
    pub(crate) async fn set_term(
        &mut self,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Result<(), ShardError> {
        let term = Term {
            number: term,
            config: TermConfig::of_new_term(config),
        };
        let db = self.owner.db().await;
        db.set_term(&term, self.env.now_millis()).await?;
        self.term = term;
        Ok(())
    }

    /// The database, for who closes it. The task ends first, as [`stop`](Self::stop) does.
    pub(crate) async fn into_db(self) -> Db<F> {
        self.owner.into_db().await
    }
}

#[cfg(test)]
#[path = "../../test/storage/replica/replica.rs"]
pub(crate) mod tests;
