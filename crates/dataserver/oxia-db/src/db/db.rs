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

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use crate::feature::Features;
use buffa::SizeCache;
use oxia_checksum::Checksum;
use oxia_key::compare::Encoder;
use oxia_metrics::{
    Counter, LatencyHistogram, Unit, labels_for_shard, new_counter, new_latency_histogram,
};
use oxia_proto::replication::Feature;
use roble::{FileFs, Fs};
use tokio::sync::Mutex;

use super::records::{put_internal, read_features, read_number, read_split_filter};
use crate::error::DbError;
use crate::kvstore::{Factory, GetBuf, Kv};
use crate::notifications::{NotificationsTrimmer, TRIMMED_NOTIFICATIONS_KEY, Tracker};
use crate::sequences::waiters::{SequenceUpdates, SequenceWaiters};
use crate::{
    DeferredSplitFilter, Notifications, SplitFilter, notifications, split_deferred_filter,
    split_filter, split_notifications,
};

/// The statistics of a shard's database, which [`Db::stats`] gives.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// The bytes that the files of the store take.
    pub db_size_bytes: u64,
    /// The reads since the database opened.
    pub read_ops_total: u64,
    /// The operations of the writes since the database opened.
    pub write_ops_total: u64,
    /// Whether the shard is a split child that still holds records of its
    /// parent outside its hash range: it can't be split until it deletes them.
    pub split_filter_pending: bool,
}

/// The target of the logs here: that of the module before it moved into a
/// file of its own, so that the filters on it still apply.
pub(super) const LOG_TARGET: &str = "oxia_db";

/// The offset of no log entry: the commit offset of a database that applied
/// none, as Go's `wal.InvalidOffset`. It is also the version id of the records
/// that the database writes for itself.
pub const INVALID_OFFSET: i64 = -1;

/// The key of the offset of the last log entry that the database applied.
pub(crate) const COMMIT_OFFSET_KEY: &[u8] = b"__oxia/commit-offset";

/// The key of the version id of the last put that the database applied.
pub(crate) const LAST_VERSION_ID_KEY: &[u8] = b"__oxia/last-version-id";

/// The key of the database's checksum, which chains the batches that applied
/// writes once `FEATURE_DB_CHECKSUM` is enabled.
pub(crate) const CHECKSUM_KEY: &[u8] = b"__oxia/checksum";

/// The start of the keys of the features that the shard enabled: each ends
/// with the number of its feature, in 10 digits.
pub(crate) const FEATURE_FLAG_PREFIX: &[u8] = b"__oxia/features/";

/// A range deletion with more records than this deletes them with one range
/// deletion, rather than one deletion each.
pub const DELETE_RANGE_THRESHOLD: usize = 100;

/// The start of the keys whose records a range scan returns as they are
/// stored: the notification batches, which are not entries. Without the slash
/// that ends the keys of the batches, as Go's range scan matches them.
pub(super) const SCANNED_AS_STORED_PREFIX: &[u8] = b"__oxia/notifications";

/// The database of a shard: its records, and what each write chains to the
/// next, the last version id and the checksum.
///
/// It applies one write at a time, and reads through the same shared
/// reference meanwhile: a read that runs while a write waits on the store sees
/// the records as they were before it. A write that starts while another
/// waits on the store waits for it.
#[derive(Debug)]
pub struct Db<F: Fs = FileFs> {
    /// The store, which the notifications trimmer borrows through a pass.
    pub(crate) kv: Rc<Kv<F>>,
    pub(super) shard: i64,
    /// The version id of the last put committed: the next put has the one
    /// after it. The writes own it and set it once they commit, holding
    /// `scratch`; the reads only get it. A `Cell`, as the database is used
    /// from one thread.
    pub(super) committed_version_id: Cell<i64>,
    /// The checksum of the batches committed, or zero before the first that
    /// `FEATURE_DB_CHECKSUM` chains. Owned as `committed_version_id`.
    pub(super) committed_checksum: Cell<Checksum>,
    /// The features enabled. The writes and [`Db::enable_feature`] own them;
    /// the reads only get them.
    pub(crate) features: Cell<Features>,
    /// The tracker of the notification batches. The database owns it: its
    /// writes give it the batches they commit, and it ends the readers when
    /// the database closes or drops.
    pub(crate) notifications_tracker: Rc<Tracker>,
    /// The task that trims the notification batches past their retention,
    /// which borrows the store, the scratch and the tracker through a pass.
    notifications_trimmer: NotificationsTrimmer,
    /// What the writes work with, kept from one write to the next (D39). The
    /// write that holds it is the only one that runs: the writes own it, a
    /// pass of the notifications trimmer takes it as a write does, and no
    /// read takes it.
    pub(crate) scratch: Rc<Mutex<Scratch>>,
    /// The waiters of the sequences. The database owns them: its writes give
    /// them the keys they commit, and they end when it closes or drops. Each
    /// waiter borrows them, from the task that waits on it, until it drops.
    pub(super) sequence_waiters: SequenceWaiters,
    /// The reads of the database, as Go's `readOpsTotal`: the gets, the lists, the
    /// range scans, and the records that the iterators of a prefix read.
    pub(super) read_ops_total: Rc<Cell<u64>>,
    /// The operations of the writes applied, as Go's `writeOpsTotal`.
    pub(super) write_ops_total: Cell<u64>,
    /// The filter of a split child, which applies the parent's entries with it.
    pub(crate) split_filter: Cell<Option<SplitFilter>>,
    /// The deferred filter of a split child that still holds records outside
    /// its hash range: its reads and its own writes skip them. The database
    /// owns it: [`Db::set_deferred_split_filter`] and the control requests
    /// that apply its steps replace it, once committed. A read takes it before
    /// it reads the store, and keeps it.
    pub(crate) deferred_split_filter: RefCell<Option<Rc<DeferredSplitFilter>>>,
    /// The notification batches that a split child inherited, or none. Owned
    /// as `deferred_split_filter`, and replaced by the writes that close them;
    /// the readers of the notifications take a copy.
    pub(crate) inherited_notifications: RefCell<split_notifications::InheritedNotifications>,
    pub(super) batch_write_latency_histo: LatencyHistogram,
    pub(super) get_latency_histo: LatencyHistogram,
    /// Shared with the lists and the scans, which record their latency once
    /// their caller drops them, as Go's iterators do once closed.
    pub(super) list_latency_histo: Rc<LatencyHistogram>,
    pub(super) put_counter: Counter,
    pub(super) delete_counter: Counter,
    pub(super) delete_ranges_counter: Counter,
    /// Shared with the prefix iterators, whose reads of records count as gets.
    pub(super) get_counter: Rc<Counter>,
    pub(super) get_sequence_updates_counter: Counter,
    pub(super) list_counter: Counter,
    pub(super) range_scan_counter: Counter,
}

/// The buffers of the writes.
#[derive(Debug, Default)]
pub(crate) struct Scratch {
    pub(super) notifications: Notifications,
    /// The key that a sequence generated.
    pub(super) key: Vec<u8>,
    /// The keys that a range deletion deletes one by one, one after the
    /// other, and where each ends.
    pub(super) range_keys: Vec<u8>,
    pub(super) range_key_ends: Vec<usize>,
    /// The keys that the sequential puts generated, for the waiters of their
    /// sequences once the write commits.
    pub(super) sequence_updates: SequenceUpdates,
    /// The sizes of the messages of an entry, as it is encoded.
    pub(crate) sizes: SizeCache,
    pub(super) dropped: Notifications,
}

impl<F: Fs> Db<F> {
    /// Opens the database of `shard`, with the key encoding `key_sorting`, or
    /// with its own when that is `None`, and reads what the writes chain from
    /// one to the next.
    ///
    /// Fails if the database has enabled a feature that this binary doesn't
    /// support, if it is the database of a split child that filters the entries
    /// of its parent, or if a record of a deferred split filter doesn't parse.
    pub async fn open(
        factory: &Factory<F>,
        namespace: &str,
        shard: i64,
        key_sorting: Option<Encoder>,
    ) -> Result<Self, DbError> {
        // On a failure, dropping the store releases its lock, as the Go
        // database closes it: nothing is flushed or merged in it yet
        let kv = factory.new_kv(namespace, shard, key_sorting).await?;
        let mut buf = GetBuf::new();
        let committed_version_id = read_number(&kv, LAST_VERSION_ID_KEY, &mut buf)
            .await?
            .unwrap_or(INVALID_OFFSET);
        let committed_checksum = read_number(&kv, CHECKSUM_KEY, &mut buf)
            .await?
            .map_or(Checksum(0), |checksum| Checksum(checksum as u32));
        let mut features = read_features(&kv).await?;
        if !committed_checksum.is_zero() {
            features.insert(Feature::FEATURE_DB_CHECKSUM);
        }
        let split_filter = read_split_filter(&kv, &mut buf).await?;
        let deferred_split_filter =
            split_deferred_filter::read_deferred_split_filter(&kv, &mut buf).await?;
        let inherited_notifications =
            split_deferred_filter::read_inherited_notifications(&kv, &mut buf).await?;
        let last_notification_offset = notifications::read_last_offset(&kv, &mut buf).await?;
        let trimmed_notifications_offset = read_number(&kv, TRIMMED_NOTIFICATIONS_KEY, &mut buf)
            .await?
            .unwrap_or(INVALID_OFFSET);
        let labels = labels_for_shard(namespace, shard);
        let counter = |name, description| new_counter(name, description, Unit::NONE, &labels);
        let kv = Rc::new(kv);
        let scratch = Rc::default();
        let notifications_tracker = Rc::new(Tracker::new(
            last_notification_offset,
            trimmed_notifications_offset,
            &labels,
        ));
        let notifications_trimmer = NotificationsTrimmer::start(
            factory.runtime(),
            namespace,
            shard,
            &kv,
            &scratch,
            &notifications_tracker,
            factory.notifications_retention,
        );
        Ok(Db {
            kv,
            shard,
            committed_version_id: Cell::new(committed_version_id),
            committed_checksum: Cell::new(committed_checksum),
            features: Cell::new(features),
            notifications_tracker,
            notifications_trimmer,
            scratch,
            sequence_waiters: SequenceWaiters::default(),
            read_ops_total: Rc::default(),
            write_ops_total: Cell::new(0),
            split_filter: Cell::new(split_filter),
            deferred_split_filter: RefCell::new(deferred_split_filter.map(Rc::new)),
            inherited_notifications: RefCell::new(inherited_notifications),
            batch_write_latency_histo: new_latency_histogram(
                "oxia_server_db_batch_write_latency",
                "The time it takes to write a batch in the db",
                &labels,
            ),
            get_latency_histo: new_latency_histogram(
                "oxia_server_db_get_latency",
                "The time it takes to get from the db",
                &labels,
            ),
            list_latency_histo: Rc::new(new_latency_histogram(
                "oxia_server_db_list_latency",
                "The time it takes to read a list from the db",
                &labels,
            )),
            put_counter: counter(
                "oxia_server_db_puts_count",
                "The total number of put operations",
            ),
            delete_counter: counter(
                "oxia_server_db_deletes_count",
                "The total number of delete operations",
            ),
            delete_ranges_counter: counter(
                "oxia_server_db_delete_ranges_count",
                "The total number of delete ranges operations",
            ),
            get_counter: Rc::new(counter(
                "oxia_server_db_gets_count",
                "The total number of get operations",
            )),
            get_sequence_updates_counter: counter(
                "oxia_server_db_get_sequence_updates_count",
                "The total number of get sequence updates operations",
            ),
            list_counter: counter(
                "oxia_server_db_lists_count",
                "The total number of list operations",
            ),
            range_scan_counter: counter(
                "oxia_server_db_range_scans_count",
                "The total number of range-scan operations",
            ),
        })
    }

    /// Stops the notifications trimmer, once its pass in progress ends, then
    /// flushes the store and closes it.
    pub async fn close(self) -> Result<(), DbError> {
        self.into_kv().await.close().await
    }

    /// Closes the store and removes its files, as Go's `Delete`.
    pub async fn delete(self) -> Result<(), DbError> {
        self.into_kv().await.delete().await
    }

    async fn into_kv(self) -> Kv<F> {
        let Db {
            kv,
            notifications_trimmer,
            ..
        } = self;
        notifications_trimmer.close().await;
        Rc::into_inner(kv).expect("only the stopped trimmer borrowed the store")
    }

    /// Makes the batches committed durable, as Go's `Flush`: the log's
    /// trimming flushes the database before it removes the entries that the
    /// database applied.
    pub async fn flush(&self) -> Result<(), DbError> {
        self.kv.flush().await
    }

    /// The statistics of the shard, as Go's `Stats`: the bytes that the files of
    /// the store take, the reads and the operations of the writes since the
    /// database opened, and whether a split child still holds records
    /// outside its hash range. It doesn't fail, as Go's, whose size Pebble
    /// tracks in memory: a size that the walk of the files can't read is 0.
    pub async fn stats(&self) -> Stats {
        let db_size_bytes = self.kv.disk_usage().await.unwrap_or_else(|error| {
            tracing::warn!(
                target: LOG_TARGET,
                shard = self.shard, %error, "Failed to read the size of the database"
            );
            0
        });
        Stats {
            db_size_bytes,
            read_ops_total: self.read_ops_total.get(),
            write_ops_total: self.write_ops_total.get(),
            split_filter_pending: self.deferred_split_filter.borrow().is_some(),
        }
    }

    /// Enables or disables the notifications, which the writes record, and
    /// the readers read. A reader that waits keeps waiting.
    pub fn enable_notifications(&self, enabled: bool) {
        self.notifications_tracker.set_enabled(enabled);
    }

    /// The features that the shard enabled.
    pub fn features(&self) -> Features {
        self.features.get()
    }

    /// The store, for what needs it directly, such as
    /// [`filter_db_for_split`](crate::filter_db_for_split), as Go's `RawKV`.
    pub fn raw_kv(&self) -> &Kv<F> {
        &self.kv
    }

    /// Enables `feature`, for the writes from now on, without recording it.
    pub fn enable_feature(&self, feature: Feature) {
        let mut features = self.features.get();
        features.insert(feature);
        self.features.set(features);
    }

    /// The checksum of the batches committed.
    pub fn checksum(&self) -> Checksum {
        self.committed_checksum.get()
    }

    /// The encoding of the keys, which gives their order in the store.
    pub fn encoder(&self) -> Encoder {
        self.kv.encoder()
    }

    /// Records the filter of a split child, as Go's `SetSplitFilter`, at
    /// `timestamp`, and flushes the database, which runs without the store's
    /// log: the filtering of the parent's snapshot before it, and the filter,
    /// survive a crash. The child applies the parent's entries with it, of the
    /// terms up to its parent's, however it applies them, as when it replays
    /// them after a restart.
    pub async fn set_split_filter(
        &self,
        filter: SplitFilter,
        timestamp: u64,
    ) -> Result<(), DbError> {
        let value = serde_json::to_vec(&filter).expect("integers serialize");
        let mut batch = self.kv.write_batch();
        put_internal(
            &mut batch,
            &mut SizeCache::new(),
            split_filter::SPLIT_FILTER_KEY,
            &value,
            timestamp,
        )?;
        batch.commit().await?;
        self.kv.flush().await?;
        self.split_filter.set(Some(filter));
        Ok(())
    }

    /// The filter recorded by [`Db::set_split_filter`], if any.
    pub fn split_filter(&self) -> Option<SplitFilter> {
        self.split_filter.get()
    }

    /// Forgets the checksum of the batches committed, as Go's `ResetChecksum`,
    /// once [`filter_db_for_split`](crate::filter_db_for_split) deleted its
    /// record. The features stay.
    pub fn reset_checksum(&self) {
        self.committed_checksum.set(Checksum(0));
    }
}
