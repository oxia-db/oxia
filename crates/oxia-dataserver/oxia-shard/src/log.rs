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

//! The log of a shard. As the [database](oxia_db), it has one owner, which alone changes it, and
//! anyone can read it:
//!
//! - who has the [`Log`] appends the entries to it, and drops what the leader of a new term doesn't
//!   have. It goes from one state of the shard to the next, with the database, and with what is
//!   committed of it ([`OpenFiles`](crate::state::OpenFiles)). The quorum of a leader has it, or the worker of a
//!   follower's stream. In the other states, nobody appends to it;
//! - everyone else has a [`LogReader`]: the [worker](crate::state::apply_committed) that applies
//!   the entries, and the streams that send them to the other members. Each follows the log with a
//!   cursor of its own, so a slow one only falls behind by itself.
//!
//! Three offsets tell how far it is. The first goes back only as the leader of a new term truncates
//! the log, and the others never do:
//!
//! - `durable_offset`: the entries up to it are on the disk of this member. The log moves it, and a
//!   cursor waits there for the next one;
//! - the [commit offset](crate::state::CommitOffset): a majority holds the entries up to it, and
//!   this member too. The state of the shard has it, and moves it. The log watches it, and never
//!   drops them;
//! - `applied_offset`: the entries up to it are in the database. The worker moves it, and the log
//!   trims up to it by itself, once it had the database flushed.
//!
//! Behind both is a [`fanwal::Log`], in the format of the Go WAL ([`fanwal::Format::V1`]), so that
//! the files stay byte for byte those of Go, and every shard can go back to the Go server.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use buffa::{Message, MessageView};
use fanwal::{Append, Buffer, CommitSubscription, CommitWatch, Cursor, Format, Hooks, Recovery};
use oxia_db::{DbError, INVALID_OFFSET, INVALID_TERM};
use oxia_key::validation::validate_namespace;
use oxia_metrics::{labels_for_shard, meter_provider};
use oxia_proto::replication::{EntryId, LogEntry, LogEntryView};
use roble::{FileFs, Fs};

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
    /// that moves, each time once `before_trim` has made durable what applying them did. It drops no
    /// entry that is `committed`, which moves too.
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
        committed: &WatchedOffset,
        before_trim: impl AsyncFn() -> io::Result<()> + 'static,
    ) -> Result<Self, ShardError> {
        let applied_offset = applied.get();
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
            .quorum_commit_watch(committed.watch())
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
            reader: LogReader::new(wal, applied.clone()),
            dir,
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

/// What reads the [`Log`] of a shard. A clone is another reader. None keeps the log open:
/// once it is closed, their cursors end, and they only tell how far it went.
///
/// The entries are [`LogEntry`](oxia_proto::replication::LogEntry)s, at offsets that are `i64`, with
/// [`INVALID_OFFSET`] for none, as in Go; fanwal's are `u64`.
#[derive(Clone, Debug)]
pub(crate) struct LogReader {
    /// fanwal's handle, which only the owner of the log writes with.
    wal: fanwal::Log,
    applied: WatchedOffset,
}

impl LogReader {
    /// The first reader of `wal`, which watches `applied`.
    fn new(wal: fanwal::Log, applied: WatchedOffset) -> Self {
        LogReader { wal, applied }
    }

    /// Where the log starts: at its first entry, or at the next one when it holds none.
    pub(crate) fn start_offset(&self) -> i64 {
        to_offset(self.wal.first_offset())
    }

    /// The offset of the last entry on the disk of this member, in the log, or, when it holds none, in
    /// the database: a snapshot brought it. [`INVALID_OFFSET`] before the first entry.
    pub(crate) fn durable_offset(&self) -> i64 {
        to_offset(self.wal.head()) - 1
    }

    /// The offset of the first entry of the log, or [`INVALID_OFFSET`] when it holds none.
    pub(crate) fn first_offset(&self) -> i64 {
        if self.is_empty() {
            INVALID_OFFSET
        } else {
            self.start_offset()
        }
    }

    /// The offset of the last durable entry of the log, or [`INVALID_OFFSET`] when it holds
    /// none. The entries appended after it are not durable yet.
    pub(crate) fn last_offset(&self) -> i64 {
        if self.is_empty() {
            INVALID_OFFSET
        } else {
            self.durable_offset()
        }
    }

    fn is_empty(&self) -> bool {
        self.durable_offset() < self.start_offset()
    }

    /// The offset that the next entry appended to the log gets: past those appended, durable
    /// or not. It goes back once an append fails, which drops those after it.
    pub(crate) fn next_offset(&self) -> i64 {
        to_offset(self.wal.next_offset())
    }

    /// The offset of the last entry applied to the database, for what applies them, which moves it: the
    /// log trims up to there.
    pub(crate) fn applied(&self) -> &WatchedOffset {
        &self.applied
    }

    /// The offset of the last entry applied to the database.
    pub(crate) fn applied_offset(&self) -> i64 {
        self.applied.get()
    }

    /// Reads the durable entries from the one at `offset` on, and waits for the next ones.
    ///
    /// # Errors
    ///
    /// Those of the log, [`fanwal::Error::Trimmed`] if it [starts](Self::start_offset) after
    /// `offset`.
    pub(crate) fn cursor(&self, offset: i64) -> Result<Cursor, ShardError> {
        Ok(self.wal.cursor(u64::try_from(offset).unwrap_or(0))?)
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
    /// The failures of the log, and [`ShardError::EntryInvalid`].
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
        let entry = entry.map_err(|source| ShardError::EntryInvalid { offset, source })?;
        Ok(entry_id(entry.term))
    }
}

/// An offset that others wait for, which only moves forward, or [`INVALID_OFFSET`] until the first
/// entry. The clones are the same one.
///
/// A log watches two of them, and one owner moves each: who has the
/// [`CommitOffset`](crate::state::CommitOffset) moves the commit offset, and the
/// [`ApplyWorker`](crate::state::apply_committed::ApplyWorker) the applied one.
#[derive(Clone, Debug)]
pub(crate) struct WatchedOffset(CommitWatch);

impl WatchedOffset {
    pub(crate) fn at(offset: i64) -> Self {
        WatchedOffset(CommitWatch::new(u64::try_from(offset).ok()))
    }

    pub(crate) fn get(&self) -> i64 {
        self.0.get().map_or(INVALID_OFFSET, to_offset)
    }

    /// Moves it to `offset`, if that is forward.
    pub(crate) fn set(&self, offset: i64) {
        if let Ok(offset) = u64::try_from(offset) {
            self.0.set(offset);
        }
    }

    pub(crate) fn subscribe(&self) -> OffsetSubscription {
        OffsetSubscription(self.0.subscribe())
    }

    /// For the log, which reads it.
    fn watch(&self) -> &CommitWatch {
        &self.0
    }
}

/// For a task that waits for an offset that moves.
#[derive(Debug)]
pub(crate) struct OffsetSubscription(CommitSubscription);

impl OffsetSubscription {
    /// Waits until it moves to the entry at `offset`, or past it. Dropped, it doesn't wait any more.
    /// It allocates nothing.
    pub(crate) fn wait(&mut self, offset: i64) -> impl Future<Output = ()> + use<'_> {
        self.0.wait(u64::try_from(offset).unwrap_or(0))
    }
}

/// An offset of fanwal as an offset of the shard.
pub(crate) fn to_offset(offset: u64) -> i64 {
    i64::try_from(offset).unwrap_or(i64::MAX)
}

/// The hooks of the log of a shard: they run what comes before a trim, and log what happens to the
/// log.
struct ShardHooks<T> {
    namespace: String,
    shard: i64,
    before_trim: T,
}

impl<T: AsyncFn() -> io::Result<()>> Hooks for ShardHooks<T> {
    /// A trim waits for it, and a failure skips the trim: fanwal tries again on the next seal or move
    /// of the applied offset.
    async fn before_trim(&self, offset: u64) -> io::Result<()> {
        (self.before_trim)().await.inspect_err(|error| {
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

// The tests, with the fixtures of the logs, which those of other modules use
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
#[path = "test/log/mod.rs"]
pub mod tests;
