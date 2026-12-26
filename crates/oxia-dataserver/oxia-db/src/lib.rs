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
//! A [`Database`] has one owner, which alone changes it, and gives everyone else a
//! [`DatabaseReader`]: a [`Db`], which a [`Factory`] opens, and its [`DbReader`]s. A write is a
//! batch of its own: the one that the Go database commits for it, byte for byte, which the checksum
//! of the database chains to the ones before. The tests hold it to the databases that the Go
//! database writes, and to the batches that it commits.
//!
//! A write also keeps what follows from its records: the entries of their secondary indexes
//! (`sec_indexes`), the keys by which the end of a session deletes its ephemeral records
//! (`session`), and their notifications (`notifications`), which the owner trims once past their
//! retention. It generates the keys of the sequences, and gives them to those who wait for them
//! (`sequences`).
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

use std::time::{Instant, SystemTime};

use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    HashRange, ListRequestView, RangeScanRequestView, ReadRequestView, WriteResponse,
};
use oxia_proto::replication::LogEntryView;
use roble::Fs;

pub use self::db::feature;
pub use self::db::{
    Applied, Db, DbReader, EndOnClose, Gets, INVALID_OFFSET, INVALID_TERM, Keys, NewTermConfig,
    Records, Rejection, Stats, Term, TermConfig, WeakDbReader,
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

/// The database of a shard, for its one owner: the records that the entries of its log give, once
/// applied, as Go's `DB`.
///
/// The owner alone changes it, with a method for each kind of change: it [applies](Self::apply) the
/// entries of the log, records the [term](Self::set_term) of the shard, keeps what is of a
/// [split](Self::split) child in the snapshot of its parent, and [trims](Self::trim_notifications)
/// the old notifications. A change has the database until it ends, so there is never another
/// beside it: each builds on the records, the version ids and the checksum that the one before
/// left. Two members that applied the same entries hold the same records, which their checksums
/// tell.
///
/// Each of them must run to its end, and so must a [snapshot](DatabaseReader::snapshot) and a
/// [flush](DatabaseReader::flush): the store may flush in any of them, and a flush that is dropped
/// halfway can leave files that never open again.
///
/// Everyone else reads it, with a clone of its [`reader`](Self::reader).
#[allow(
    async_fn_in_trait,
    reason = "a shard's tasks run on the thread of its slot: their futures are not sent"
)]
pub trait Database {
    /// The file system of its files.
    type Fs: Fs;
    /// What reads it.
    type Reader: DatabaseReader<Fs = Self::Fs>;

    /// What reads the database: whoever reads it beside its owner takes a clone.
    fn reader(&self) -> &Self::Reader;

    /// Applies `entry`, a committed one of the log: the one after the last applied. It applies the
    /// same on every member, whether it leads or not. Returns what it did.
    ///
    /// `range` is the hash range that the stream of the leader gives a split child, which observes
    /// its parent: the child applies the entry filtered to it. A child filters the entries of its
    /// parent all the same without one, as when it replays its log, by the range that its
    /// [split](Self::split) recorded; and while it still holds the records of the other child, it
    /// applies them whole, as the parent did.
    ///
    /// `response` is where the response of the write goes, for a client that waits for it: an empty
    /// one, which stays so if the write is rejected, or fails, or if the entry holds none.
    ///
    /// # Errors
    ///
    /// An entry that fails changes no record, as a leader appends one request in each. The database
    /// takes it again, unless its store failed for good.
    /// - [`DbError::OutOfOrder`]: the entry isn't the one after the last applied.
    /// - [`DbError::InvalidEntry`], [`DbError::UnknownEntryType`],
    ///   [`DbError::UnsupportedControlRequest`]: the entry holds no request that this version knows.
    /// - [`DbError::UnsupportedFeatures`]: the entry enables a feature that this binary doesn't
    ///   support. Applying the ones after it without the feature would silently diverge from the
    ///   members that have it.
    /// - [`DbError::CorruptedRecord`], [`DbError::InvalidShadowKey`]: a record that the write reads
    ///   is damaged.
    /// - Those of the store.
    async fn apply(
        &mut self,
        entry: &LogEntryView<'_>,
        range: Option<&HashRange>,
        response: Option<&mut WriteResponse>,
    ) -> Result<Applied, DbError>;

    /// Records `term`, which the shard is fenced in, as of `timestamp`, in milliseconds since the
    /// epoch: it isn't in the log. It is durable once recorded, and the entries applied from then
    /// on record notifications if its configuration says so.
    ///
    /// # Errors
    ///
    /// - [`DbError::InvalidTerm`]: the term is before the one recorded, which stays.
    /// - Those of the store: the term is recorded, or not. The same one can be recorded again.
    async fn set_term(&mut self, term: &Term, timestamp: u64) -> Result<(), DbError>;

    /// Makes the database the one of the split child of `range`, once the snapshot of its parent is
    /// in it: it keeps the records of its range. `timestamp` is as of [`set_term`](Self::set_term).
    /// It is durable once done.
    ///
    /// If the term of the parent, which the snapshot records, pins
    /// `FEATURE_SPLIT_DEFERRED_FILTER`, the child holds the other records until its leader proposes
    /// the steps that delete them ([`is_split_pending`](DatabaseReader::is_split_pending)). Without
    /// it, this deletes them.
    ///
    /// # Errors
    ///
    /// Those of the store, and a notification batch that is damaged. Some of the other records are
    /// left then: the same call deletes them.
    async fn split(&mut self, range: &SplitRange, timestamp: u64) -> Result<(), DbError>;

    /// Deletes the notifications that are past their retention `now`, which the configuration of
    /// the database sets. The members trim theirs apart, each by its own clock: the checksum
    /// doesn't count it.
    ///
    /// The owner runs a pass once it is [due](Self::next_trim), between two entries.
    ///
    /// # Errors
    ///
    /// Those of the store, and a batch that is damaged. It deletes none then: the next pass does.
    async fn trim_notifications(&mut self, now: SystemTime) -> Result<(), DbError>;

    /// When the next pass over the notifications is due: a tenth of their retention after the last
    /// one, whether it failed or not, or after the open, within 500 ms and 5 minutes.
    fn next_trim(&self) -> Instant;

    /// Closes the database, which flushes it, once every reader is dropped, with the reads in
    /// progress, which have one each. Those of the clients have a
    /// [moment](FactoryConfig::close_grace) to end, and it then [ends](DbReader::end_on_close) those
    /// left. The readers of its notifications and of its sequences hold none: they end.
    ///
    /// # Errors
    ///
    /// Those of the store, which is closed all the same.
    async fn close(self) -> Result<(), DbError>;

    /// Closes the database, as [`close`](Self::close) does, and removes its files.
    ///
    /// # Errors
    ///
    /// Those of the store.
    async fn delete(self) -> Result<(), DbError>;
}

/// A read in progress that a database can end, as it closes: one of a client that may stop taking
/// the results. Nothing runs the read then, not even to end it, and the database would wait for it.
pub trait ReadInProgress {
    /// Ends the read: drops all that it has of the database, before this returns.
    fn end(&self);
}

/// What reads the [`Database`] of a shard: for the clients of its leader, for a new leader, for a
/// member that starts from its files, and for the log, which has it flushed.
///
/// A read that runs beside a change sees the database as it was before it. A clone is another
/// reader, and each keeps the database open. So does the cursor of a read, which has a reader of
/// its own: dropping it ends the read, wherever that was.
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
    fn read<'request>(
        &self,
        request: &'request ReadRequestView<'request>,
    ) -> Gets<'request, Self::Fs>;

    /// The keys in the range of `request`, through its index if it names one: those of the records
    /// as they are when it starts. The end that a request asks to include is a part of the range on
    /// a shard with `FEATURE_RANGE_END_INCLUSIVE` only: the cursor [says](Keys::is_end_inclusive)
    /// whether it is.
    ///
    /// # Errors
    ///
    /// Those of the store, and a record that is damaged.
    async fn list(&self, request: &ListRequestView<'_>) -> Result<Keys<Self::Fs>, DbError>;

    /// The records in the range of `request`, through its index if it names one, as they are when
    /// it starts. The end of the range is as of [`list`](Self::list).
    ///
    /// # Errors
    ///
    /// Those of the store, and a record that is damaged.
    async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
    ) -> Result<Records<Self::Fs>, DbError>;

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
    /// change made before it, and the database takes others meanwhile. It must run to its end, as a
    /// change of the [`Database`].
    ///
    /// # Errors
    ///
    /// - [`DbError::SnapshotExists`]: the directory of the snapshot holds files already.
    /// - [`DbError::Store`]: the store failed, which can leave a part of the snapshot behind, until
    ///   the server starts again.
    async fn snapshot(&self) -> Result<Snapshot<Self::Fs>, DbError>;

    /// Makes durable what was applied: the log trims an entry only after that. It must run to its
    /// end, as a change of the [`Database`].
    ///
    /// # Errors
    ///
    /// Those of the store.
    async fn flush(&self) -> Result<(), DbError>;
}
