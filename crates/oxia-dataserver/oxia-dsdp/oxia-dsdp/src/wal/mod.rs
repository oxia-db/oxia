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

//! The log of a shard: a [`fanwal::Log`] in the format of the Go WAL
//! ([`fanwal::Format::V1`]), so that the files stay byte for byte those of Go,
//! and every shard can go back to the Go server.
//!
//! `open` opens the log of a shard in the directory of the [`WalOptions`],
//! where it caches its entries in the data slot's [`fanwal::Buffer`]. The
//! shard holds the log, and the two watches that it
//! sets: the offset that its database applied, which the log trims up to by
//! itself, and the offset that a quorum committed, below which the log never
//! drops an entry. `ShardLog` reads and writes the log in the shard's terms:
//! [`LogEntry`]s, and offsets that are `i64`, with [`INVALID_OFFSET`] for none,
//! as in Go; fanwal's are `u64`.

mod hooks;
mod log;
mod open;
mod read;
mod watches;

use fanwal::{Append, Entry};
use oxia_proto::replication::{EntryId, LogEntry};

use crate::error::WalError;

pub(crate) use self::hooks::{FlushDatabase, ShardHooks};
pub use self::log::INVALID_OFFSET;
pub(crate) use self::log::{appended_crc, commit_watch, set_applied, set_committed};
pub use self::open::{DEFAULT_SEGMENT_SIZE, WalOptions, max_entry_size, remove, shard_dir};
pub(crate) use self::open::{LogStart, open};
pub(crate) use self::watches::Watches;

// The fixtures of the logs, which the tests of other modules use
#[cfg(any(test, feature = "test-util"))]
pub use self::log::tests;

/// A shard's view of its [`fanwal::Log`]: its entries are [`LogEntry`]s, at
/// the offsets of the shard.
pub(crate) trait ShardLog {
    /// The offset of the first entry, or [`INVALID_OFFSET`] when there is
    /// none.
    fn first_entry_offset(&self) -> i64;

    /// The offset of the last durable entry, or [`INVALID_OFFSET`] when there
    /// is none. The entries appended after it are not durable yet.
    fn last_offset(&self) -> i64;

    /// The offset that the next durable entry gets.
    fn head_offset(&self) -> i64;

    /// The offset that the next entry appended gets: past those appended, durable or
    /// not. Back at [`head_offset`](Self::head_offset) once an append fails, which
    /// drops those after it.
    fn next_entry_offset(&self) -> i64;

    /// Whether the log holds no entry.
    fn is_empty(&self) -> bool;

    /// Appends `entry`, encoded in `buf`, at its own offset: the future resolves
    /// once it is durable, to its offset and its CRC. It fails at once with
    /// [`fanwal::Error::OutOfOrder`], and nothing is written, unless the offset
    /// is the next one of the log: an append before it failed, or an entry is
    /// missing.
    fn append_entry(&self, entry: &LogEntry, buf: &mut Vec<u8>) -> Append;

    /// Drops the entries after `last_safe_offset`.
    ///
    /// # Errors
    ///
    /// [`fanwal::Error::BelowCommit`] when that drops an entry that a quorum
    /// committed: a bug of the caller. [`fanwal::Error::OutOfRange`] past the
    /// head, and the failures of the log.
    async fn truncate_after(&self, last_safe_offset: i64) -> Result<(), WalError>;

    /// Empties the log, whose next entry is at `offset`, chained after the CRC
    /// `previous_crc`: a member that has neither the entry before nor its CRC, as after
    /// a snapshot, gets both from the leader.
    ///
    /// # Errors
    ///
    /// [`fanwal::Error::BelowCommit`] when `offset` is committed, and the failures of
    /// the log.
    async fn start_at(&self, offset: i64, previous_crc: u32) -> Result<(), WalError>;

    /// The durable entry at `offset`.
    ///
    /// # Errors
    ///
    /// [`fanwal::Error::Trimmed`] below the first entry,
    /// [`fanwal::Error::OutOfRange`] at or past the head, and the failures of
    /// the log.
    async fn read(&self, offset: i64) -> Result<Entry, WalError>;

    /// The id of the last durable entry, or the invalid one if the log holds
    /// none, as Go's `getLastEntryIdInWal`.
    ///
    /// # Errors
    ///
    /// Those of [`read`](Self::read), and [`WalError::Decode`].
    async fn last_entry_id(&self) -> Result<EntryId, WalError>;

    /// The id of the last entry of `term` or of an earlier one, or the invalid
    /// one if the log has none, as Go's `getHighestEntryOfTerm`. The terms of
    /// the entries never go down, so it finds it by a binary search, which
    /// reads the entries forward.
    ///
    /// # Errors
    ///
    /// Those of [`read`](Self::read), and [`WalError::Decode`].
    async fn highest_entry_of_term(&self, term: i64) -> Result<EntryId, WalError>;
}
