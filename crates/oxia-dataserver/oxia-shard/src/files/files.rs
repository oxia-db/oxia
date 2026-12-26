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

//! The log and the replica of a shard.

use std::rc::Rc;

use oxia_db::{Database, DatabaseReader, INVALID_OFFSET};
use oxia_key::compare::Encoder;
use roble::Fs;

use crate::error::ShardError;
use crate::log::{ShardHooks, ShardLog};
use crate::replica::Replica;
use crate::shard::ShardEnv;

/// What a shard has on this member: its log, and its replica, whose database the log is applied to.
///
/// It goes from one role of the shard to the next. A role that writes to the log takes the two apart:
/// the log goes to its quorum, or to its upstream, which gives it back as the role ends. Both stay
/// open meanwhile: only a snapshot, or another sorting of the keys, replaces them.
///
/// The database opens first, and closes last. The log opens after the last entry that the database
/// applied, and has it flushed before it trims.
pub(crate) struct Files<F: Fs, R> {
    pub(crate) log: ShardLog,
    pub(crate) replica: Replica<F, R>,
}

impl<F: Fs + 'static, R: 'static> Files<F, R> {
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
            Ok(log) => {
                let replica = Replica::new(env, log.clone(), db);
                Ok(Files { log, replica })
            }
            Err(error) => {
                let _ = db.close().await;
                Err(error)
            }
        }
    }

    /// Closes the files, and opens them again with `key_sorting`, which converts the database. The
    /// member still knows what its leaders told it. After a failure, the shard
    /// [recovers](Self::recover).
    pub(crate) async fn convert(self, key_sorting: Encoder) -> Result<Self, ShardError> {
        let env = Rc::clone(self.replica.env());
        let heard = self.log.offsets().heard_offset();
        self.close().await?;
        let files = Files::open(env, Some(key_sorting)).await?;
        files.log.offsets().hear(heard);
        Ok(files)
    }

    /// Opens the files as they are on disk, after a failure closed them: the shard goes on with
    /// them, and still knows the commit offset that its leaders told it, `heard`. None if they
    /// don't open: the next call that opens the shard tries again.
    pub(crate) async fn recover(env: Rc<ShardEnv<F, R>>, heard: i64) -> Option<Self> {
        let (namespace, shard) = (env.namespace.clone(), env.shard);
        tracing::warn!(namespace, shard, "Recovering database after a failure");
        let opened = Files::open(env, None).await;
        let opened = opened.inspect_err(|error| {
            tracing::error!(
                namespace,
                shard,
                %error,
                "Failed to recover database, the shard is closed until its next call"
            );
        });
        let files = opened.ok()?;
        files.log.offsets().hear(heard);
        Some(files)
    }

    /// Drops the entries of the log after `head_offset`, the last one that it has in common with
    /// the leader. Returns the offset of the last one left.
    ///
    /// # Errors
    ///
    /// - [`ShardError::TruncateBelowCommitOffset`]: that drops entries that the database
    ///   applied.
    /// - [`ShardError::Unavailable`]: the log failed, or refused to drop an entry that a
    ///   majority committed.
    pub(crate) async fn truncate(&mut self, head_offset: i64) -> Result<i64, ShardError> {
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
            let env = self.replica.env();
            tracing::error!(
                namespace = env.namespace,
                shard = env.shard,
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

    /// Closes the log, then the database, once every reader of it is dropped, such as those of the
    /// reads in progress. Both close even when one fails to.
    pub(crate) async fn close(self) -> Result<(), ShardError> {
        let db = self.replica.into_db().await;
        let log = self.log.close().await;
        db.close().await?;
        log
    }

    /// Closes the log and the database, as [`close`](Self::close) does, and removes their files.
    pub(crate) async fn delete(self) -> Result<(), ShardError> {
        let env = Rc::clone(self.replica.env());
        let db = self.replica.into_db().await;
        let log = self.log.delete(&env).await;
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
        let env = Rc::clone(self.replica.env());
        let db = self.replica.into_db().await;
        let log = self.log.delete(&env).await;
        let db = db.close().await.map_err(ShardError::from);
        log.map_err(|error| error.unavailable("failed to delete WAL"))?;
        db.map_err(|error| error.unavailable("failed to close Database"))
    }
}

#[cfg(test)]
#[path = "../test/files/files.rs"]
pub(crate) mod tests;
