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

use buffa::{Message, MessageView};
use fanwal::{Append, Log};
use oxia_db::{Db, DbError, INVALID_OFFSET, INVALID_TERM, TermOptions};
use oxia_key::compare::Encoder;
use oxia_proto::replication::{EntryId, LogEntry, LogEntryView};
use roble::Fs;

use super::log::{self, ShardHooks, delete_log};
use super::offsets::{Offsets, to_offset};
use crate::error::ShardError;
use crate::shard::ShardEnv;
use crate::sm::StateMachine;
use crate::{Role, ShardStatus, TermConfig};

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
        let log = log::open(
            &env.config.log_options,
            &env.config.log_buffer,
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

    /// The status of the shard in `role`, which isn't the leader's: only a leader
    /// reports its statistics and its features.
    pub(crate) fn status(&self, role: Role) -> ShardStatus {
        ShardStatus {
            term: self.term,
            role,
            head_offset: self.next_offset() - 1,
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

/// The log, in the terms of the shard: its entries are [`LogEntry`]s, at offsets that are
/// `i64`, with [`INVALID_OFFSET`] for none, as in Go; fanwal's are `u64`.
impl<F: Fs, R> Storage<F, R> {
    /// The offset of the first entry of the log, or [`INVALID_OFFSET`] when it holds none.
    pub(crate) fn first_offset(&self) -> i64 {
        let first = self.log.first_offset();
        if first < self.log.head() {
            to_offset(first)
        } else {
            INVALID_OFFSET
        }
    }

    /// The offset of the last durable entry of the log, or [`INVALID_OFFSET`] when it holds
    /// none. The entries appended after it are not durable yet.
    pub(crate) fn last_offset(&self) -> i64 {
        let head = self.log.head();
        if self.log.first_offset() < head {
            to_offset(head) - 1
        } else {
            INVALID_OFFSET
        }
    }

    /// The offset that the next entry appended to the log gets: past those appended, durable
    /// or not. It goes back once an append fails, which drops those after it.
    pub(crate) fn next_offset(&self) -> i64 {
        to_offset(self.log.next_offset())
    }

    /// Appends `entry`, encoded in `buf`, to the log, at its own offset: the future resolves
    /// once it is durable, to its offset and its CRC. It fails at once with
    /// [`fanwal::Error::OutOfOrder`], and nothing is written, unless the offset is the
    /// [next one](Self::next_offset): an append before it failed, or an entry is missing.
    pub(crate) fn append(&self, entry: &LogEntry, buf: &mut Vec<u8>) -> Append {
        buf.clear();
        entry.encode(buf);
        // An entry holds its own offset: the log refuses it at any other
        let offset = u64::try_from(entry.offset).unwrap_or(u64::MAX);
        self.log.append(offset, buf)
    }

    /// The id of the last durable entry of the log, or the invalid one when it holds none, as
    /// Go's `getLastEntryIdInWal`.
    ///
    /// # Errors
    ///
    /// Those of [`entry_id`](Self::entry_id).
    pub(crate) async fn last_entry_id(&self) -> Result<EntryId, ShardError> {
        self.entry_id(self.last_offset()).await
    }

    /// The id of the entry at `offset`, which the log holds, or the invalid one at
    /// [`INVALID_OFFSET`].
    ///
    /// # Errors
    ///
    /// The failures of the log, and [`ShardError::InvalidEntry`].
    pub(crate) async fn entry_id(&self, offset: i64) -> Result<EntryId, ShardError> {
        let entry_id = |term| EntryId {
            term,
            offset,
            ..EntryId::default()
        };
        if offset == INVALID_OFFSET {
            return Ok(entry_id(INVALID_TERM));
        }
        let mut cursor = self.log.cursor(u64::try_from(offset).unwrap_or(0))?;
        let entry = cursor.next().await?.ok_or(fanwal::Error::Closed)?;
        let entry = LogEntryView::decode_view(&entry);
        let entry = entry.map_err(|source| ShardError::InvalidEntry { offset, source })?;
        Ok(entry_id(entry.term))
    }
}

#[cfg(test)]
#[path = "../../test/replica/storage/storage.rs"]
pub(crate) mod tests;
