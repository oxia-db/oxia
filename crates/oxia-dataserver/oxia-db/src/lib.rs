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

//! The database of a shard: the records that the entries of its log give, once applied, as
//! `oxiad/dataserver/database` is in Go, on a roble store where the Go server has Pebble
//! (`docs/rust/2-architecture.md` §5).
//!
//! A shard writes to its [`Database`], and everyone else reads it, with a [`DatabaseReader`]: a [`Db`]
//! and its [`DbReader`]s, which a [`Factory`] opens. A write is a batch of its own: the one that the
//! Go database commits for it, byte for byte, which the checksum of the database chains to the ones
//! before. The tests hold it to the databases that the Go database writes, and to the batches that
//! it commits.
//!
//! A write also keeps what follows from its records: the entries of their secondary indexes
//! (`sec_indexes`), the keys by which the end of a session deletes its ephemeral records
//! (`session`), and their notifications (`notifications`), which a task of the database trims once
//! past their retention. It generates the keys of the sequences, and gives them to those who wait
//! for them (`sequences`).
//!
//! A split child filters the snapshot and the entries of its parent to its hash range, or holds all
//! the records of its parent until the split completes, with a deferred filter: its reads and its
//! own writes apply it, and the child deletes the other records in steps. Of the notifications that
//! it inherits, it delivers those of its side of the split (`split`).
//!
//! Not ported yet: Go's logs of an open that finds no notification, and of a pass of the trimmer that
//! doesn't fail.

mod db;
mod error;
mod factory;
#[cfg(not(any(test, feature = "test-util")))]
mod kvstore;
#[cfg(any(test, feature = "test-util"))]
pub mod kvstore;
mod notifications;
mod sec_indexes;
mod sequences;
mod session;
mod split;

use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{ListRequestView, RangeScanRequestView, ReadRequestView};
use roble::Fs;

pub use self::db::feature;
pub use self::db::{
    Change, Db, DbReader, Gets, INVALID_OFFSET, INVALID_TERM, Keys, NewTermConfig, Records,
    Rejection, Stats, Term, TermConfig, WeakDbReader, Written,
};
pub use self::error::DbError;
pub use self::factory::{Checkpoint, CheckpointState, Factory, FactoryConfig};
pub use self::kvstore::{Snapshot, SnapshotChunk, SnapshotLoader};
pub use self::notifications::{NotificationBatches, NotificationsReader};
pub use self::sequences::waiters::SequenceUpdates;
pub use self::session::{StoredSession, StoredSessions, session_key};
pub use self::split::SplitRange;

use self::feature::Features;

// The tests of `db`, whose helpers the tests of other modules use
#[cfg(any(test, feature = "test-util"))]
pub use self::db::tests;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
oxia_rt::test_global_allocator!();

/// The database of a shard: the records that the entries of its log give, once applied, as Go's
/// `DB`.
///
/// [`write`](Self::write) is the only way to change it: one change at a time, and the entries of the
/// log in their order, whoever calls it. Two members that applied the same entries hold the same
/// records, which their checksums tell. Everything else reads, with a clone of its
/// [`reader`](Self::reader).
///
/// A clone is another handle on the same database, which keeps it open, as a reader does:
/// [`close`](Self::close) and [`delete`](Self::delete) wait until the others are dropped, and so for
/// the reads in progress, which borrow one.
#[allow(
    async_fn_in_trait,
    reason = "a shard's tasks run on the thread of its slot: their futures are not sent"
)]
pub trait Database: Clone {
    /// The file system of its files.
    type Fs: Fs;
    /// What reads it.
    type Reader: DatabaseReader<Fs = Self::Fs>;

    /// What reads the database: whoever reads it beside the shard takes a clone.
    fn reader(&self) -> &Self::Reader;

    /// Makes `change`, and returns what it did. Changes that are asked for at once are made one
    /// after the other, in the order of the calls. A call must run to its end: dropped before, its
    /// change is made, or not.
    ///
    /// # Errors
    ///
    /// An entry that fails changes no record, as a leader appends one request in each; [`Change`]
    /// says what a term or a split that fails leaves. The database takes the same change again,
    /// unless its store failed for good:
    /// - [`DbError::OutOfOrder`]: the entry isn't the one after the last applied.
    /// - [`DbError::InvalidEntry`], [`DbError::UnknownEntryType`],
    ///   [`DbError::UnsupportedControlRequest`]: the entry holds no request that this version knows.
    /// - [`DbError::UnsupportedFeatures`]: the entry enables a feature that this binary doesn't
    ///   support. Applying the ones after it without the feature would silently diverge from the
    ///   members that have it.
    /// - [`DbError::InvalidTerm`]: the term is before the one recorded.
    /// - [`DbError::CorruptedRecord`], [`DbError::InvalidShadowKey`]: a record that the write reads
    ///   is damaged.
    /// - Those of the store.
    async fn write(&self, change: Change<'_>) -> Result<Written, DbError>;

    /// Closes the database, which flushes it, once every other handle is dropped. The readers of
    /// its notifications and of its sequences hold none: they end.
    ///
    /// # Errors
    ///
    /// Those of the store, which is closed all the same.
    ///
    /// # Panics
    ///
    /// If two handles close the database, or delete it, at once: each would wait for the other.
    async fn close(self) -> Result<(), DbError>;

    /// Closes the database, as [`close`](Self::close) does, and removes its files.
    ///
    /// # Errors
    ///
    /// Those of the store.
    async fn delete(self) -> Result<(), DbError>;
}

/// What reads the [`Database`] of a shard: for the clients of its leader, for a new leader, for a
/// member that starts from its files, and for the log, which has it flushed.
///
/// A read that runs beside a write sees the database as it was before it. A clone is another
/// reader, and each keeps the database open.
#[allow(
    async_fn_in_trait,
    reason = "a shard's tasks run on the thread of its slot: their futures are not sent"
)]
pub trait DatabaseReader: Clone {
    /// The file system of the files of the database.
    type Fs: Fs;

    /// The offset of the last entry applied, or [`INVALID_OFFSET`] without any.
    fn applied_offset(&self) -> i64;

    /// The term that the shard recorded last, with its configuration, or [`INVALID_TERM`] without
    /// any.
    fn term(&self) -> Term;

    /// The features that the entries applied so far enabled.
    fn features(&self) -> Features;

    /// How the keys sort.
    fn key_sorting(&self) -> Encoder;

    /// Whether a split child still holds records of its parent outside its hash range: its leader
    /// proposes the steps that delete them (`SplitFilterRequest`).
    fn is_split_pending(&self) -> bool;

    /// The size of the database, and what it did since it opened.
    async fn stats(&self) -> Stats;

    /// The records of the gets of `request`, in their order, each through its index if it names
    /// one.
    fn read<'a>(&'a self, request: &'a ReadRequestView<'a>) -> Gets<'a, Self::Fs>;

    /// The keys in the range of `request`, through its index if it names one: those of the records
    /// as they are when it starts.
    ///
    /// # Errors
    ///
    /// Those of the store, and a record that is damaged.
    async fn list(&self, request: &ListRequestView<'_>) -> Result<Keys<'_, Self::Fs>, DbError>;

    /// The records in the range of `request`, through its index if it names one, as they are when
    /// it starts.
    ///
    /// # Errors
    ///
    /// Those of the store, and a record that is damaged.
    async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
    ) -> Result<Records<'_, Self::Fs>, DbError>;

    /// The last key of `sequence`, if it has one, then the key of each write that commits one.
    ///
    /// # Errors
    ///
    /// Those of the store.
    async fn sequence_updates(&self, sequence: &[u8]) -> Result<SequenceUpdates, DbError>;

    /// The notifications of the entries after the offset `after`.
    fn notifications(&self, after: i64) -> NotificationsReader<Self::Fs>;

    /// The offset of the last notifications that the retention deleted, or [`INVALID_OFFSET`].
    fn trimmed_notifications_offset(&self) -> i64;

    /// The sessions that a new leader restores, and the ephemeral records whose session is gone.
    ///
    /// # Errors
    ///
    /// Those of the store, and a record that is damaged.
    async fn sessions(&self) -> Result<StoredSessions, DbError>;

    /// A snapshot of the files, for a member that starts from them, or for a backup. It holds every
    /// change made before it, and the database takes others meanwhile.
    ///
    /// # Errors
    ///
    /// - [`DbError::SnapshotExists`]: the directory of the snapshot holds files already.
    /// - [`DbError::Store`]: the store failed, which can leave a part of the snapshot behind, until
    ///   the server starts again.
    async fn snapshot(&self) -> Result<Snapshot<Self::Fs>, DbError>;

    /// Makes durable what was applied: the log trims an entry only after that.
    ///
    /// # Errors
    ///
    /// Those of the store.
    async fn flush(&self) -> Result<(), DbError>;
}
