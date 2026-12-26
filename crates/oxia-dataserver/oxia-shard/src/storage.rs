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

//! The log and the database of a shard on this member.

use std::rc::Rc;

use fanwal::Log;
use oxia_db::{Db, DbError, INVALID_TERM, TermOptions};
use oxia_key::compare::Encoder;
use oxia_proto::replication::EntryId;
use roble::Fs;

use crate::ShardEnv;
use crate::error::ShardError;
use crate::sm::StateMachine;
use crate::term::{Role, ShardStatus, TermConfig};
use crate::wal::{self, INVALID_OFFSET, Offsets, ShardHooks, ShardLog};

/// The log and the database of a shard on this member, in its term. Each part of the
/// shard holds a clone, which is another handle on the same ones.
///
/// They stay open when the shard changes role: only a snapshot, or another sorting
/// of the keys, replaces them.
pub(crate) struct Storage<F: Fs, R> {
    pub(crate) env: Rc<ShardEnv<F, R>>,
    /// The term that the database recorded, or [`INVALID_TERM`].
    pub(crate) term: i64,
    pub(crate) options: TermOptions,
    /// One part of the shard writes to it at a time: the quorum of a leader, or the
    /// stream of a follower.
    pub(crate) log: Log,
    pub(crate) offsets: Offsets,
    pub(crate) sm: StateMachine<F>,
}

impl<F: Fs, R> Clone for Storage<F, R> {
    fn clone(&self) -> Self {
        Storage {
            env: Rc::clone(&self.env),
            term: self.term,
            options: self.options.clone(),
            log: self.log.clone(),
            offsets: self.offsets.clone(),
            sm: self.sm.clone(),
        }
    }
}

impl<F: Fs + 'static, R> Storage<F, R> {
    /// Opens the database of the shard, with the key sorting `key_sorting`, or with
    /// its own without one, then its log, whose recovery discards only the entries
    /// past those that the database applied.
    pub(crate) async fn open(
        env: Rc<ShardEnv<F, R>>,
        key_sorting: Option<Encoder>,
    ) -> Result<Self, ShardError> {
        let db = Db::open(
            &env.config.kv_factory,
            &env.namespace,
            env.shard,
            key_sorting,
        )
        .await?;
        let read = async {
            let (term, options) = db.read_term().await?;
            db.enable_notifications(options.notifications_enabled);
            Ok::<_, DbError>((term, options, db.read_commit_offset().await?))
        };
        let (term, options, applied_offset) = match read.await {
            Ok(read) => read,
            Err(error) => {
                let _ = db.close().await;
                return Err(error.into());
            }
        };
        let sm = StateMachine::new(db);
        let flush = sm.flush_before_trim();
        let offsets = Offsets::at(applied_offset);
        let log = wal::open(
            &env.config.wal_options,
            &env.config.wal_buffer,
            ShardHooks::new(&env.namespace, env.shard, flush),
            &offsets,
        );
        match log.await {
            Ok(log) => Ok(Storage {
                env,
                term,
                options,
                log,
                offsets,
                sm,
            }),
            Err(error) => {
                let _ = sm.close().await;
                Err(error)
            }
        }
    }

    /// Closes the log and the database, and opens them again with `key_sorting`, which
    /// converts the database. After a failure, the shard [recovers](Self::recover).
    pub(crate) async fn convert(self, key_sorting: Encoder) -> Result<Self, ShardError> {
        let env = Rc::clone(&self.env);
        self.close().await?;
        Storage::open(env, Some(key_sorting)).await
    }

    /// Opens the log and the database as they are on disk, after a failure closed them: the
    /// shard goes on with them. None if they don't open: the next call that opens the shard
    /// tries again.
    pub(crate) async fn recover(env: Rc<ShardEnv<F, R>>) -> Option<Self> {
        let (namespace, shard) = (env.namespace.clone(), env.shard);
        tracing::warn!(namespace, shard, "Recovering database after a failure");
        let opened = Storage::open(env, None).await;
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

    /// Records `term`, with the options of `config`: every member keeps its term
    /// across a restart, and never goes back to an earlier one.
    pub(crate) async fn record_term(
        &mut self,
        term: i64,
        config: Option<&TermConfig>,
    ) -> Result<(), ShardError> {
        let options = TermOptions::of_new_term(config);
        let now = self.env.now_millis();
        self.sm.update_term(term, &options, now).await?;
        self.sm.enable_notifications(options.notifications_enabled);
        self.term = term;
        self.options = options;
        Ok(())
    }

    /// Checks that `term`, of a call, is the one of the shard.
    pub(crate) fn check_term(&self, term: i64) -> Result<(), ShardError> {
        let current = self.term;
        if term == current {
            Ok(())
        } else {
            Err(ShardError::InvalidTerm { term, current })
        }
    }

    /// The last entry of the log, durable. A log that holds none ends where the
    /// database does, as after a snapshot: its head is the last entry applied, of no
    /// term.
    pub(crate) async fn head(&self) -> Result<EntryId, ShardError> {
        let head = self.log.last_entry_id().await?;
        let applied_offset = self.offsets.applied_offset();
        if head.offset == INVALID_OFFSET && applied_offset != INVALID_OFFSET {
            return Ok(EntryId {
                term: INVALID_TERM,
                offset: applied_offset,
                ..EntryId::default()
            });
        }
        Ok(head)
    }

    /// The status of the shard in `role`, which isn't the leader's: only a leader
    /// reports its statistics and its features.
    pub(crate) fn status(&self, role: Role) -> ShardStatus {
        ShardStatus {
            term: self.term,
            role,
            head_offset: self.log.next_entry_offset() - 1,
            commit_offset: self.offsets.applied_offset(),
            stats: None,
            term_features: None,
        }
    }

    /// Closes the log, then the database, once every other handle on it is dropped.
    /// Both close even when one fails to.
    pub(crate) async fn close(self) -> Result<(), ShardError> {
        let log = self.log.close().await;
        self.sm.close().await?;
        Ok(log?)
    }

    /// Closes the log and the database, and removes their files.
    pub(crate) async fn delete(self) -> Result<(), ShardError> {
        let log = delete_log(&self.env, self.log).await;
        self.sm.delete().await?;
        log
    }
}

/// Removes `log` and its files. A log that failed may not delete itself: its directory
/// goes all the same.
pub(crate) async fn delete_log<F: Fs, R>(env: &ShardEnv<F, R>, log: Log) -> Result<(), ShardError> {
    if log.delete().await.is_ok() {
        return Ok(());
    }
    wal::remove(&env.config.wal_options, &env.namespace, env.shard).await
}
