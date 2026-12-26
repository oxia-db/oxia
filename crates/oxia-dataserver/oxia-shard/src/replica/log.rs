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

//! The log of a shard: where it is, how it opens, what it holds, what the shard does when things
//! happen to it, and how it goes.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use buffa::{Message, MessageView};
use fanwal::{Append, Buffer, Cursor, Format, Hooks, Log, Recovery};
use oxia_db::{DatabaseReader, INVALID_OFFSET, INVALID_TERM, WeakDbReader};
use oxia_key::validation::validate_namespace;
use oxia_metrics::{labels_for_shard, meter_provider};
use oxia_proto::replication::{EntryId, LogEntry, LogEntryView};
use roble::Fs;

use super::offsets::{Offsets, to_offset};
use crate::LogConfig;
use crate::error::ShardError;
use crate::shard::ShardEnv;

/// The format of the logs: the Go WAL's, so that every shard can go back to the
/// Go server. fanwal's own, [`Format::V2`], is an opt-in for later: its entries take more
/// room in a segment, which the quorum counts in the size of the largest.
const LOG_FORMAT: Format = Format::V1;

/// The log of a shard on this member, and how far it is committed and applied. A clone is another
/// handle on it.
///
/// One part of the shard writes to it at a time: the quorum of a leader, or the upstream of a
/// follower.
///
/// Its entries are [`LogEntry`]s, at offsets that are `i64`, with [`INVALID_OFFSET`] for none, as
/// in Go; fanwal's are `u64`.
#[derive(Clone)]
pub(crate) struct ShardLog {
    log: Log,
    offsets: Offsets,
}

impl ShardLog {
    /// Opens the log of the shard of `hooks`, or creates it, and recovers it. The database applied
    /// the entries up to `applied_offset`: a damaged tail after them, which a crash cut short, is
    /// discarded, and a log that ends before them, as one whose entries a snapshot replaced,
    /// starts over after them.
    ///
    /// The log caches its entries in `buffer`, the data slot's, and reads its [`Offsets`] as they
    /// move: it trims the entries applied, and never drops one that is committed.
    ///
    /// # Errors
    ///
    /// [`ShardError::InvalidNamespace`], and the failures of the log.
    pub(super) async fn open<F: Fs>(
        config: &LogConfig,
        buffer: &Buffer,
        hooks: ShardHooks<F>,
        applied_offset: i64,
    ) -> Result<Self, ShardError> {
        let offsets = Offsets::at(applied_offset);
        let (namespace, shard) = (hooks.namespace.clone(), hooks.shard);
        let next_offset = u64::try_from(applied_offset + 1).unwrap_or(0);
        let log = Log::builder(shard_dir(config, &namespace, shard)?)
            .format(LOG_FORMAT)
            .segment_size(config.segment_size)
            .buffer(buffer)
            .commit_watch(&offsets.applied)
            .quorum_commit_watch(&offsets.commit)
            .initial_offset(next_offset)
            .meter_provider(meter_provider())
            .metric_attributes(&labels_for_shard(&namespace, shard))
            .hooks(hooks)
            .open()
            .await?;
        if log.head() < next_offset {
            tracing::info!(
                namespace,
                shard,
                head = log.head(),
                next_offset,
                "The wal ends before the database: starting it over"
            );
            log.reset(next_offset, 0).await?;
        }
        Ok(ShardLog { log, offsets })
    }

    /// How far the log is committed and applied.
    pub(crate) fn offsets(&self) -> &Offsets {
        &self.offsets
    }

    /// Where the log starts: at its first entry, or at the next one when it holds none.
    pub(crate) fn start_offset(&self) -> i64 {
        to_offset(self.log.first_offset())
    }

    /// Where the log ends: after its last durable entry, or where it
    /// [starts](Self::start_offset) when it holds none.
    pub(crate) fn end_offset(&self) -> i64 {
        to_offset(self.log.head())
    }

    /// The offset of the first entry of the log, or [`INVALID_OFFSET`] when it holds none.
    pub(crate) fn first_offset(&self) -> i64 {
        if self.start_offset() < self.end_offset() {
            self.start_offset()
        } else {
            INVALID_OFFSET
        }
    }

    /// The offset of the last durable entry of the log, or [`INVALID_OFFSET`] when it holds
    /// none. The entries appended after it are not durable yet.
    pub(crate) fn last_offset(&self) -> i64 {
        if self.start_offset() < self.end_offset() {
            self.end_offset() - 1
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

    /// Reads the durable entries from the one at `offset` on, and waits for the next ones.
    ///
    /// # Errors
    ///
    /// Those of the log, [`fanwal::Error::Trimmed`] if it [starts](Self::start_offset) after
    /// `offset`.
    pub(crate) fn cursor(&self, offset: i64) -> Result<Cursor, ShardError> {
        Ok(self.log.cursor(u64::try_from(offset).unwrap_or(0))?)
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
        let mut cursor = self.cursor(offset)?;
        let entry = cursor.next().await?.ok_or(fanwal::Error::Closed)?;
        let entry = LogEntryView::decode_view(&entry);
        let entry = entry.map_err(|source| ShardError::InvalidEntry { offset, source })?;
        Ok(entry_id(entry.term))
    }

    /// Empties the log, which goes on at `offset`, chained after `previous_crc`: the CRC of the
    /// entry before it, which this member doesn't hold.
    ///
    /// # Errors
    ///
    /// Those of the log, which drops no entry that is committed.
    pub(crate) async fn reset(&self, offset: i64, previous_crc: u32) -> Result<(), ShardError> {
        let offset = u64::try_from(offset).unwrap_or(0);
        Ok(self.log.reset(offset, previous_crc).await?)
    }

    /// Drops the entries after `head_offset`.
    ///
    /// # Errors
    ///
    /// Those of the log, [`fanwal::Error::BelowCommit`] if one of them is committed: it then drops
    /// none.
    pub(super) async fn truncate(&self, head_offset: i64) -> Result<(), fanwal::Error> {
        let next_offset = u64::try_from(head_offset + 1).unwrap_or(0);
        self.log.truncate(next_offset).await
    }

    /// Closes the log, for every handle on it.
    ///
    /// # Errors
    ///
    /// Those of the log, which is closed all the same.
    pub(super) async fn close(self) -> Result<(), ShardError> {
        Ok(self.log.close().await?)
    }

    /// Closes the log, which is the one of the shard of `env`, and removes its files. One that
    /// failed may not delete itself: its directory goes all the same.
    ///
    /// # Errors
    ///
    /// The file system failed.
    pub(super) async fn delete<F: Fs, R>(self, env: &ShardEnv<F, R>) -> Result<(), ShardError> {
        if self.log.delete().await.is_ok() {
            return Ok(());
        }
        let dir = shard_dir(&env.config.log_config, &env.namespace, env.shard)?;
        Ok(fanwal::remove(dir).await?)
    }
}

/// The directory of the log of `shard` of `namespace`:
/// `<base_dir>/<namespace>/shard-<shard>`, as in Go.
///
/// # Errors
///
/// [`ShardError::InvalidNamespace`]: `namespace` can't name a directory.
fn shard_dir(config: &LogConfig, namespace: &str, shard: i64) -> Result<PathBuf, ShardError> {
    validate_namespace(namespace)?;
    Ok(config
        .base_dir
        .join(namespace)
        .join(format!("shard-{shard}")))
}

/// The hooks of the log of a shard: they flush the database before a trim,
/// and log what happens to the log.
pub(super) struct ShardHooks<F: Fs> {
    namespace: String,
    shard: i64,
    /// The log holds no handle that keeps it open: it closes before the database.
    db: WeakDbReader<F>,
}

impl<F: Fs> ShardHooks<F> {
    /// The hooks of the log of `shard` of `namespace`, whose entries `db` applies.
    pub(super) fn new(namespace: &str, shard: i64, db: WeakDbReader<F>) -> Self {
        ShardHooks {
            namespace: namespace.to_owned(),
            shard,
            db,
        }
    }
}

impl<F: Fs> Hooks for ShardHooks<F> {
    /// Makes durable what the database applied, before the log trims the entries: the database
    /// keeps no log of its own, and a crash loses what its memtables hold, which it applies again
    /// from this one. A trim waits for the flush, and a failed flush skips it: fanwal tries again
    /// on the next seal or move of the applied offset.
    async fn before_trim(&self, offset: u64) -> io::Result<()> {
        let Some(db) = self.db.upgrade() else {
            return Ok(());
        };
        let flushed = db.flush().await.map_err(io::Error::other);
        flushed.inspect_err(|error| {
            tracing::warn!(
                namespace = self.namespace,
                shard = self.shard,
                offset,
                %error,
                "Failed to flush the database before trimming the wal"
            );
        })
    }

    async fn on_recover(&self, recovery: Recovery) {
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            head = recovery.head,
            dropped_bytes = recovery.dropped_bytes,
            created = recovery.created,
            "Opened the wal"
        );
    }

    async fn on_disk_full(&self) {
        tracing::warn!(
            namespace = self.namespace,
            shard = self.shard,
            "The disk has no room for the next segment of the wal"
        );
    }

    async fn on_write_error(&self, error: Arc<io::Error>) {
        tracing::warn!(
            namespace = self.namespace,
            shard = self.shard,
            %error,
            "A write of the wal failed: it fails the writes until the disk recovers"
        );
    }

    async fn on_failed(&self, error: Arc<io::Error>) {
        tracing::error!(
            namespace = self.namespace,
            shard = self.shard,
            %error,
            "The wal stopped for good: the shard fails its writes until the server restarts"
        );
    }
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../test/replica/log.rs"]
pub mod tests;
