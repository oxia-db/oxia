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

//! The log of a shard: where it is, how it opens, what changes it, and how it goes.

use std::io;
use std::path::PathBuf;

use buffa::Message;
use fanwal::{Append, Buffer, Format};
use oxia_db::DbError;
use oxia_key::validation::validate_namespace;
use oxia_metrics::{labels_for_shard, meter_provider};
use oxia_proto::replication::LogEntry;
use roble::{FileFs, Fs};

use super::hooks::ShardHooks;
use super::{LogReader, WatchedOffset};
use crate::LogConfig;
use crate::error::ShardError;

/// The format of the logs: the Go WAL's, so that every shard can go back to the
/// Go server. fanwal's own, [`Format::V2`], is an opt-in for later: its entries take more
/// room in a segment, which the quorum counts in the size of the largest.
const LOG_FORMAT: Format = Format::V1;

/// The log of a shard on this member, for its one owner, which alone changes it. Everyone else reads
/// it, with a clone of its [`reader`](Self::reader).
pub(crate) struct Log {
    /// Its first reader, which has what it shares with the others.
    reader: LogReader,
    /// Where its files are.
    dir: PathBuf,
    /// The highest commit offset that a leader told this member, or its own if none did.
    heard_offset: i64,
    /// The buffer that the entries are encoded in, kept from one to the next (D39).
    encoded: Vec<u8>,
}

impl Log {
    /// Opens the log of `shard` of `namespace`, or creates it, and recovers it. The database applied
    /// the entries up to `applied`: a damaged tail after them, which a crash cut short, is
    /// discarded, and a log that ends before them, as one whose entries a snapshot replaced,
    /// starts over after them.
    ///
    /// The log caches its entries in `buffer`, the data slot's. It trims them up to `applied`, as
    /// that moves, each time once `before_trim` has made durable what applying them did.
    ///
    /// # Errors
    ///
    /// [`ShardError::NamespaceInvalid`], and the failures of the log.
    pub(crate) async fn open(
        config: &LogConfig,
        buffer: &Buffer,
        namespace: &str,
        shard: i64,
        applied: &WatchedOffset,
        before_trim: impl AsyncFn() -> io::Result<()> + 'static,
    ) -> Result<Self, ShardError> {
        let applied_offset = applied.get();
        // What is applied is committed
        let quorum_commit = WatchedOffset::at(applied_offset);
        let next_offset = u64::try_from(applied_offset + 1).unwrap_or(0);
        let dir = shard_dir(config, namespace, shard)?;
        let hooks = ShardHooks {
            namespace: namespace.to_owned(),
            shard,
            before_trim,
        };
        let wal = fanwal::Log::builder(&dir)
            .format(LOG_FORMAT)
            .segment_size(config.segment_size)
            .buffer(buffer)
            .commit_watch(applied.watch())
            .quorum_commit_watch(quorum_commit.watch())
            .initial_offset(next_offset)
            .meter_provider(meter_provider())
            .metric_attributes(&labels_for_shard(namespace, shard))
            .hooks(hooks)
            .open()
            .await?;
        if wal.head() < next_offset {
            tracing::info!(
                namespace,
                shard,
                head = wal.head(),
                next_offset,
                "The wal ends before the database: starting it over"
            );
            wal.reset(next_offset, 0).await?;
        }
        Ok(Log {
            reader: LogReader::new(wal, quorum_commit, applied.clone()),
            dir,
            heard_offset: applied_offset,
            encoded: Vec::new(),
        })
    }

    /// Removes the log of `shard` of `namespace`, which isn't open, if there is one. No crash
    /// brings it back once this returns.
    ///
    /// # Errors
    ///
    /// [`ShardError::NamespaceInvalid`], and the failures of the file system.
    pub(crate) async fn remove(
        config: &LogConfig,
        namespace: &str,
        shard: i64,
    ) -> Result<(), ShardError> {
        fanwal::remove(shard_dir(config, namespace, shard)?).await?;
        // That syncs nothing for a log that is gone already, and the process of an earlier removal
        // can have died before it did
        match FileFs.sync_dir(&config.base_dir.join(namespace)).await {
            // The namespace has no log
            Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            synced => Ok(synced.map_err(DbError::from)?),
        }
    }

    /// What reads the log: whoever reads it beside its owner takes a clone.
    pub(crate) fn reader(&self) -> &LogReader {
        &self.reader
    }

    /// Appends `entry` to the log, at its own offset: the future resolves once it is durable, to its
    /// offset and its CRC. It fails at once with [`fanwal::Error::OutOfOrder`], and nothing is
    /// written, unless the offset is the [next one](LogReader::next_offset): an append before it
    /// failed, or an entry is missing.
    pub(crate) fn append(&mut self, entry: &LogEntry) -> Append {
        self.encoded.clear();
        entry.encode(&mut self.encoded);
        // An entry holds its own offset: the log refuses it at any other
        let offset = u64::try_from(entry.offset).unwrap_or(u64::MAX);
        self.reader.wal.append(offset, &self.encoded)
    }

    /// Moves the quorum commit offset to `offset`, if that is forward: a majority holds the entries
    /// up to it, and so does this member. The log never drops them from then on.
    pub(crate) fn commit_up_to(&mut self, offset: i64) {
        self.reader.quorum_commit.set(offset);
    }

    /// The highest commit offset that a leader told this member, which can be past what the
    /// member holds.
    pub(crate) fn heard_offset(&self) -> i64 {
        self.heard_offset
    }

    /// A leader told this member that the entries up to `offset` are committed.
    pub(crate) fn hear(&mut self, offset: i64) {
        self.heard_offset = self.heard_offset.max(offset);
    }

    /// Forgets what the leaders told this member, which led since: it knows what its own
    /// quorum committed.
    pub(crate) fn forget_heard(&mut self) {
        self.heard_offset = self.reader.quorum_commit_offset();
    }

    /// Empties the log, which goes on at `offset`, chained after `previous_crc`: the CRC of the
    /// entry before it, which this member doesn't hold.
    ///
    /// # Errors
    ///
    /// Those of the log, which drops no entry that is committed.
    pub(crate) async fn reset(&mut self, offset: i64, previous_crc: u32) -> Result<(), ShardError> {
        let offset = u64::try_from(offset).unwrap_or(0);
        Ok(self.reader.wal.reset(offset, previous_crc).await?)
    }

    /// Drops the entries after `head_offset`.
    ///
    /// # Errors
    ///
    /// Those of the log, [`fanwal::Error::BelowCommit`] if one of them is committed: it then drops
    /// none.
    pub(crate) async fn truncate(&mut self, head_offset: i64) -> Result<(), fanwal::Error> {
        let next_offset = u64::try_from(head_offset + 1).unwrap_or(0);
        self.reader.wal.truncate(next_offset).await
    }

    /// Closes the log, for its readers too.
    ///
    /// # Errors
    ///
    /// Those of the log, which is closed all the same.
    pub(crate) async fn close(self) -> Result<(), ShardError> {
        Ok(self.reader.wal.close().await?)
    }

    /// Closes the log, as [`close`](Self::close) does, and removes its files. One that failed may not
    /// delete itself: its directory goes all the same.
    ///
    /// # Errors
    ///
    /// The file system failed.
    pub(crate) async fn delete(self) -> Result<(), ShardError> {
        if self.reader.wal.delete().await.is_ok() {
            return Ok(());
        }
        Ok(fanwal::remove(self.dir).await?)
    }
}

/// The directory of the log of `shard` of `namespace`:
/// `<base_dir>/<namespace>/shard-<shard>`, as in Go.
///
/// # Errors
///
/// [`ShardError::NamespaceInvalid`]: `namespace` can't name a directory.
fn shard_dir(config: &LogConfig, namespace: &str, shard: i64) -> Result<PathBuf, ShardError> {
    validate_namespace(namespace)?;
    Ok(config
        .base_dir
        .join(namespace)
        .join(format!("shard-{shard}")))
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
#[path = "../../test/storage/log/log.rs"]
pub mod tests;
