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

//! A shard's database, as `oxiad/dataserver/database` is in Go, on a roble
//! store where the Go server has Pebble (`docs/rust/2-architecture.md` §5).
//!
//! [`Db`] applies the requests of the log's entries, each in a batch of its
//! own: the batch that the Go database commits for it, byte for byte, which
//! the database's checksum chains to the ones before. Its tests hold roble to
//! the databases that the Go database writes, and to the batches it commits.
//!
//! A split child filters the snapshot of its parent, and the parent's entries,
//! to its hash range (`split_filter`), or holds all the records of its parent
//! until the split completes, with a deferred filter that its reads and its own
//! writes apply, and that it deletes the other records with, in steps
//! (`split_deferred_filter`). It delivers, of the notifications that it
//! inherits, those of its side of the split (`split_notifications`).
//!
//! Each database runs the trimmer of its notifications from its open to its
//! close (`notifications::trimmer`).
//!
//! Not ported yet: the checkpoints, the metrics, and the logs other than those
//! of the operations that a write applies, of a reader of the notifications
//! that waits, and of a pass of the trimmer that fails.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::io::Write as _;
use std::ops::{Deref, DerefMut};
use std::path::PathBuf;
use std::rc::Rc;

use buffa::{
    DecodeError, EnumValue, Message, MessageField, MessageView, RepeatedView, SizeCache, ViewEncode,
};
use oxia_common::compare::Encoder;
use oxia_common::constant::INTERNAL_KEY_PREFIX;
use oxia_common::crc::Checksum;
use oxia_common::feature::{self, Features};
use oxia_common::metric::{
    Counter, LatencyHistogram, Unit, labels_for_shard, new_counter, new_latency_histogram,
};
use oxia_common::validation::InvalidNamespace;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRangeRequestView, DeleteRangeResponse, DeleteRequestView, DeleteResponse, GetRequestView,
    GetResponse, KeyComparisonType, ListRequestView, PutRequestView, PutResponse,
    RangeScanRequestView, Status, WriteRequestView, WriteResponse,
};
use oxia_proto::proto::__buffa::view::oneof::control_request;
use oxia_proto::proto::ControlRequestView;
use oxia_proto::proto::StorageEntryView;
use oxia_proto::replication::{Feature, ShardStats};
use oxia_runtime::{Instant, Runtime};
use roble::{FileFs, Fs};
use tokio::sync::Mutex;

use self::kvstore::{
    Comparison, Factory, GetBuf, IteratorOpts, Kv, Snapshot, SnapshotReader, WriteBatch,
};
use self::notifications::{
    NOTIFICATIONS_PREFIX, NotificationsTrimmer, TRIMMED_NOTIFICATIONS_KEY, Tracker,
};
use self::sequences::SequenceError;
use self::sequences::waiters::{SequenceUpdates, SequenceWaiters};

mod checkpoint;
pub use self::checkpoint::{Checkpoint, read_checkpoint};
pub mod kvstore;
mod notifications;
mod sequences;
pub(crate) mod split_deferred_filter;
mod split_filter;
pub mod split_notifications;
mod term;

pub use self::notifications::{NotificationBatches, Notifications, NotificationsReader};
pub use self::sequences::waiters::SequenceWaiter;
pub use self::split_deferred_filter::{DeferredSplitFilter, KeptRecordsIter};
pub use self::split_filter::{SplitFilter, filter_db_for_split, filter_write_request_for_split};
pub use self::term::{INVALID_TERM, TermOptions};

/// The offset of no log entry: the commit offset of a database that applied
/// none, as Go's `wal.InvalidOffset`. It is also the version id of the records
/// that the database writes for itself.
pub const INVALID_OFFSET: i64 = -1;

/// The key of the offset of the last log entry that the database applied.
const COMMIT_OFFSET_KEY: &[u8] = b"__oxia/commit-offset";

/// The key of the version id of the last put that the database applied.
const LAST_VERSION_ID_KEY: &[u8] = b"__oxia/last-version-id";

/// The key of the database's checksum, which chains the batches that applied
/// writes once `FEATURE_DB_CHECKSUM` is enabled.
const CHECKSUM_KEY: &[u8] = b"__oxia/checksum";

/// The start of the keys of the features that the shard enabled: each ends
/// with the number of its feature, in 10 digits.
const FEATURE_FLAG_PREFIX: &[u8] = b"__oxia/features/";

/// A range deletion with more records than this deletes them with one range
/// deletion, rather than one deletion each.
pub const DELETE_RANGE_THRESHOLD: usize = 100;

/// The start of the keys whose records a range scan returns as they are
/// stored: the notification batches, which are not entries. Without the slash
/// that ends the keys of the batches, as Go's range scan matches them.
const SCANNED_AS_STORED_PREFIX: &[u8] = b"__oxia/notifications";

/// What a write does besides the records it puts and deletes, as Go's
/// `UpdateOperationCallback`: the leader's keeps the shadow keys of the
/// sessions and the secondary indexes in step with the records. A write takes
/// it mutably, so that it keeps the buffers of its keys from one write to the
/// next (D39).
#[allow(
    async_fn_in_trait,
    reason = "a shard's tasks run on the thread of its core: their futures are not sent"
)]
pub trait UpdateCallback {
    /// The status of `put` before it is applied: OK, or the status that fails
    /// it. It changes nothing.
    fn validate_put(&self, put: &PutRequestView<'_>, features: Features) -> Status;

    /// Writes to `batch` what the put of `key` does besides its record: OK, or
    /// the status that fails it. `key` is the put's, or the one that its
    /// sequence generated, and `existing` the entry of the record that it
    /// replaces, if any.
    async fn on_put<F: Fs>(
        &mut self,
        batch: &mut WriteBatch<'_, F>,
        notifications: &mut Notifications,
        key: &[u8],
        put: &PutRequestView<'_>,
        existing: Option<&StorageEntryView<'_>>,
        features: Features,
    ) -> Result<Status, DbError>;

    /// Writes to `batch` what the deletion of the record at `key`, whose entry
    /// is `entry`, does besides deleting it.
    async fn on_delete<F: Fs>(
        &mut self,
        batch: &mut WriteBatch<'_, F>,
        notifications: &mut Notifications,
        key: &[u8],
        entry: &StorageEntryView<'_>,
        features: Features,
    ) -> Result<(), DbError>;
}

/// The callback of the writes that do nothing besides their records, as Go's
/// `NoOpCallback`.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoOpCallback;

impl UpdateCallback for NoOpCallback {
    fn validate_put(&self, _: &PutRequestView<'_>, _: Features) -> Status {
        Status::OK
    }

    async fn on_put<F: Fs>(
        &mut self,
        _: &mut WriteBatch<'_, F>,
        _: &mut Notifications,
        _: &[u8],
        _: &PutRequestView<'_>,
        _: Option<&StorageEntryView<'_>>,
        _: Features,
    ) -> Result<Status, DbError> {
        Ok(Status::OK)
    }

    async fn on_delete<F: Fs>(
        &mut self,
        _: &mut WriteBatch<'_, F>,
        _: &mut Notifications,
        _: &[u8],
        _: &StorageEntryView<'_>,
        _: Features,
    ) -> Result<(), DbError> {
        Ok(())
    }
}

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
    kv: Rc<Kv<F>>,
    shard: i64,
    /// The version id of the last put committed: the next put has the one
    /// after it. The writes own it and set it once they commit, holding
    /// `scratch`; the reads only get it. A `Cell`, as the database is used
    /// from one thread.
    committed_version_id: Cell<i64>,
    /// The checksum of the batches committed, or zero before the first that
    /// `FEATURE_DB_CHECKSUM` chains. Owned as `committed_version_id`.
    committed_checksum: Cell<Checksum>,
    /// The features enabled. The writes and [`Db::enable_feature`] own them;
    /// the reads only get them.
    features: Cell<Features>,
    /// The tracker of the notification batches. The database owns it: its
    /// writes give it the batches they commit, and it ends the readers when
    /// the database closes or drops.
    notifications_tracker: Rc<Tracker>,
    /// The task that trims the notification batches past their retention,
    /// which borrows the store, the scratch and the tracker through a pass.
    notifications_trimmer: NotificationsTrimmer,
    /// What the writes work with, kept from one write to the next (D39). The
    /// write that holds it is the only one that runs: the writes own it, and
    /// no read takes it.
    scratch: Rc<Mutex<Scratch>>,
    /// The waiters of the sequences. The database owns them: its writes give
    /// them the keys they commit, and they end when it closes or drops. Each
    /// waiter borrows them, from the task that waits on it, until it drops.
    sequence_waiters: SequenceWaiters,
    /// The reads of the database, as Go's `readOpsTotal`: the gets, the lists, the
    /// range scans, and the records that the iterators of a prefix read.
    read_ops_total: Rc<Cell<u64>>,
    /// The operations of the writes applied, as Go's `writeOpsTotal`.
    write_ops_total: Cell<u64>,
    /// The filter of a split child, which applies the parent's entries with it.
    split_filter: Cell<Option<SplitFilter>>,
    /// The deferred filter of a split child that still holds records outside
    /// its hash range: its reads and its own writes skip them. A read takes it
    /// before it reads the store, and keeps it.
    deferred_split_filter: RefCell<Option<Rc<DeferredSplitFilter>>>,
    /// The notification batches that a split child inherited, or none.
    inherited_notifications: RefCell<split_notifications::InheritedNotifications>,
    batch_write_latency_histo: LatencyHistogram,
    get_latency_histo: LatencyHistogram,
    /// Shared with the lists and the scans, which record their latency once
    /// their caller drops them, as Go's iterators do once closed.
    list_latency_histo: Rc<LatencyHistogram>,
    put_counter: Counter,
    delete_counter: Counter,
    delete_ranges_counter: Counter,
    /// Shared with the prefix iterators, whose reads of records count as gets.
    get_counter: Rc<Counter>,
    get_sequence_updates_counter: Counter,
    list_counter: Counter,
    range_scan_counter: Counter,
}

/// The buffers of the writes.
#[derive(Debug, Default)]
struct Scratch {
    notifications: Notifications,
    /// The key that a sequence generated.
    key: Vec<u8>,
    /// The keys that a range deletion deletes one by one, one after the
    /// other, and where each ends.
    range_keys: Vec<u8>,
    range_key_ends: Vec<usize>,
    /// The keys that the sequential puts generated, for the waiters of their
    /// sequences once the write commits.
    sequence_updates: SequenceUpdates,
    /// The sizes of the messages of an entry, as it is encoded.
    sizes: SizeCache,
    /// The notifications of the records that the deferred split filter drops,
    /// which it records none of: they are always disabled.
    dropped: Notifications,
}

impl<F: Fs> Db<F> {
    /// Opens the database of `shard`, with the key encoding `key_sorting`, or
    /// with its own when that is `None`, and reads what the writes chain from
    /// one to the next.
    ///
    /// Fails if the database has enabled a feature that this binary doesn't
    /// support, or if a record of a split, such as its filter, doesn't parse.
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
        let counter = |name, description| new_counter(name, description, Unit("count"), &labels);
        let kv = Rc::new(kv);
        let scratch = Rc::default();
        let notifications_tracker = Rc::new(Tracker::new(
            last_notification_offset,
            trimmed_notifications_offset,
            &labels,
        ));
        let notifications_trimmer = NotificationsTrimmer::start(
            kv.runtime(),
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
            put_counter: counter("oxia_server_db_puts", "The total number of put operations"),
            delete_counter: counter(
                "oxia_server_db_deletes",
                "The total number of delete operations",
            ),
            delete_ranges_counter: counter(
                "oxia_server_db_delete_ranges",
                "The total number of delete ranges operations",
            ),
            get_counter: Rc::new(counter(
                "oxia_server_db_gets",
                "The total number of get operations",
            )),
            get_sequence_updates_counter: counter(
                "oxia_server_db_get_sequence_updates",
                "The total number of get sequence updates operations",
            ),
            list_counter: counter(
                "oxia_server_db_lists",
                "The total number of list operations",
            ),
            range_scan_counter: counter(
                "oxia_server_db_range_scans",
                "The total number of range-scan operations",
            ),
        })
    }

    /// Stops the notifications trimmer, once its pass in progress ends, then
    /// flushes the store and closes it.
    pub async fn close(self) -> Result<(), DbError> {
        self.into_kv().await.close().await
    }

    /// The statistics of the shard, as Go's `Stats`: the bytes that the files of
    /// the store take, the reads and the operations of the writes since the
    /// database opened, and whether a split child still holds records outside
    /// its hash range.
    pub async fn stats(&self) -> Result<ShardStats, DbError> {
        Ok(ShardStats {
            db_size_bytes: self.kv.disk_usage().await?,
            read_ops_total: self.read_ops_total.get(),
            write_ops_total: self.write_ops_total.get(),
            split_filter_pending: self.deferred_split_filter.borrow().is_some(),
            ..ShardStats::default()
        })
    }

    /// Closes the store and removes its files, as Go's `Delete`.
    pub async fn delete(self) -> Result<(), DbError> {
        self.into_kv().await.delete().await
    }

    /// The store, once the notifications trimmer, which borrows it, stopped.
    async fn into_kv(self) -> Kv<F> {
        let Db {
            kv,
            notifications_trimmer,
            ..
        } = self;
        notifications_trimmer.close().await;
        Rc::into_inner(kv).expect("only the stopped trimmer borrowed the store")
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
    /// [`filter_db_for_split`], as Go's `RawKV`.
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
    /// once [`filter_db_for_split`] deleted its record. The features stay.
    pub fn reset_checksum(&self) {
        self.committed_checksum.set(Checksum(0));
    }

    /// Applies the write request of the log entry at `commit_offset`, in a
    /// batch of its own, and writes what it did to `response`.
    ///
    /// A request that is rejected has no effect: its batch only records the
    /// offset, as applied, and it returns [`DbError::WriteRejected`]. On any
    /// other error, nothing is committed. Either way, the response says
    /// nothing.
    pub async fn process_write(
        &self,
        request: WriteRequestView<'_>,
        commit_offset: i64,
        timestamp: u64,
        callback: &mut impl UpdateCallback,
        response: &mut WriteResponse,
    ) -> Result<(), DbError> {
        let split_filter = self.deferred_split_filter();
        if split_filter.is_some() {
            // A write of the child's own terms: the notification batches before
            // it are its parent's
            self.close_inherited_notifications(commit_offset, timestamp)
                .await?;
        }
        self.write_with_filter(
            request,
            commit_offset,
            timestamp,
            callback,
            response,
            split_filter.as_deref(),
        )
        .await
    }

    /// Applies the write of [`Db::process_write`], with the deferred filter of
    /// a split child, `split_filter`, for the writes of its own terms, which
    /// don't see the records it doesn't keep.
    async fn write_with_filter(
        &self,
        request: WriteRequestView<'_>,
        commit_offset: i64,
        timestamp: u64,
        callback: &mut impl UpdateCallback,
        response: &mut WriteResponse,
        split_filter: Option<&DeferredSplitFilter>,
    ) -> Result<(), DbError> {
        self.put_counter.add(request.puts.len() as u64);
        self.delete_counter.add(request.deletes.len() as u64);
        self.delete_ranges_counter
            .add(request.delete_ranges.len() as u64);
        let timer = self.batch_write_latency_histo.timer(self.kv.runtime());
        let result = self
            .apply_write(
                request,
                commit_offset,
                timestamp,
                callback,
                response,
                split_filter,
            )
            .await;
        timer.done();
        if result.is_err() {
            // What the operations before the failure did isn't committed: Go
            // returns no response
            response.clear();
        }
        result
    }

    /// Applies the write of [`Db::process_write`]. On an error, `response`
    /// still says what the operations before it did.
    async fn apply_write(
        &self,
        request: WriteRequestView<'_>,
        commit_offset: i64,
        timestamp: u64,
        callback: &mut impl UpdateCallback,
        response: &mut WriteResponse,
        split_filter: Option<&DeferredSplitFilter>,
    ) -> Result<(), DbError> {
        let mut scratch = self.scratch.lock().await;
        let scratch = &mut *scratch;
        let mut batch = self.kv.write_batch();
        scratch.notifications.start(
            self.notifications_tracker.enabled(),
            self.shard,
            commit_offset,
            timestamp,
        );
        scratch
            .notifications
            .set_split_filter(split_filter.cloned());
        scratch.sequence_updates.clear();
        let mut write = Write {
            batch: &mut batch,
            scratch,
            features: self.features.get(),
            version_id: self.committed_version_id.get(),
            timestamp,
            callback,
            records_deleted: false,
            split_filter,
        };
        let ops = request.puts.len() + request.deletes.len() + request.delete_ranges.len();
        let applied = write.apply(request, response).await;
        if write.records_deleted {
            // Whether the write commits or not
            self.notifications_tracker.records_deleted();
        }
        match applied {
            Err(DbError::WriteRejected(rejection)) => {
                drop(batch);
                return self
                    .reject_write(rejection, commit_offset, timestamp, &mut scratch.sizes)
                    .await;
            }
            result => result?,
        }
        self.write_ops_total
            .set(self.write_ops_total.get() + ops as u64);
        let version_id = write.version_id;

        let sizes = &mut scratch.sizes;
        put_number(
            &mut batch,
            sizes,
            COMMIT_OFFSET_KEY,
            commit_offset,
            timestamp,
        )?;
        put_number(
            &mut batch,
            sizes,
            LAST_VERSION_ID_KEY,
            version_id,
            timestamp,
        )?;
        scratch.notifications.write(&mut batch)?;
        let mut checksum = self.committed_checksum.get();
        if !checksum.is_zero() || self.features.get().contains(Feature::FEATURE_DB_CHECKSUM) {
            checksum = batch.checksum(checksum);
            // The CRC as it is, not the masked value of a stored CRC, as Go
            // records it
            let crc = i64::from(checksum.0);
            put_number(&mut batch, &mut scratch.sizes, CHECKSUM_KEY, crc, timestamp)?;
        }
        batch.commit().await?;
        self.committed_version_id.set(version_id);
        self.committed_checksum.set(checksum);
        self.notifications_tracker.committed(&scratch.notifications);
        // Only once committed, as in Go: a waiter must never get a key that
        // no record has, e.g. of a write that failed after its sequential put
        for (sequence, key) in scratch.sequence_updates.iter() {
            self.sequence_waiters.updated(sequence, key);
        }
        Ok(())
    }

    /// Records the write request at `commit_offset` as applied, with no
    /// effect, and returns why it was rejected. The leader answers the client
    /// with the error and moves on: failing the log entry instead would leave
    /// the followers retrying it forever, and no other replica could become
    /// leader.
    ///
    /// Only the commit offset is written, and the checksum is left as it is:
    /// the records, the notifications and the checksum are those of a replica
    /// that dropped the request without recording it, like the leaders of the
    /// versions before.
    async fn reject_write(
        &self,
        rejection: Rejection,
        commit_offset: i64,
        timestamp: u64,
        sizes: &mut SizeCache,
    ) -> Result<(), DbError> {
        let mut batch = self.kv.write_batch();
        put_number(
            &mut batch,
            sizes,
            COMMIT_OFFSET_KEY,
            commit_offset,
            timestamp,
        )?;
        batch.commit().await?;
        Err(DbError::WriteRejected(rejection))
    }

    /// Applies the control request of the log entry at `commit_offset`, in a
    /// batch of its own, and returns the checksum of the database as it was
    /// before, which the request records.
    ///
    /// A step of the deferred filter of a split child drops the records that
    /// the child doesn't keep, with what `callback` deletes with them, and
    /// the last step ends the filter.
    ///
    /// Fails on a request to enable a feature that this binary doesn't
    /// support: applying the entries after it with the feature off would
    /// silently diverge from the replicas that support it.
    pub async fn process_control_request(
        &self,
        request: ControlRequestView<'_>,
        commit_offset: i64,
        timestamp: u64,
        callback: &mut impl UpdateCallback,
    ) -> Result<Checksum, DbError> {
        let mut step = None;
        let features = match request.value {
            Some(control_request::Value::FeatureEnable(enable)) => enable.features,
            // The checksum that it records is the one returned
            Some(control_request::Value::RecordChecksum(_)) => RepeatedView::default(),
            Some(control_request::Value::SplitFilter(split_filter)) => {
                step = Some(split_filter);
                RepeatedView::default()
            }
            None => return Err(DbError::UnsupportedControlRequest),
        };
        let unsupported = feature::unsupported(features.iter().copied());
        if !unsupported.is_empty() {
            return Err(DbError::UnsupportedFeatures(unsupported));
        }

        let mut scratch = self.scratch.lock().await;
        let Scratch {
            key,
            sizes,
            dropped,
            ..
        } = &mut *scratch;
        let mut batch = self.kv.write_batch();
        put_number(
            &mut batch,
            sizes,
            COMMIT_OFFSET_KEY,
            commit_offset,
            timestamp,
        )?;
        // In the order of the request, as Go writes them
        for feature in features.iter() {
            let number = feature.to_i32();
            feature_flag_key(number, key);
            put_number(&mut batch, sizes, key, i64::from(number), timestamp)?;
        }
        let mut split_filter = None;
        let mut inherited = None;
        if let Some(step) = &step {
            split_filter = self
                .apply_split_filter(&mut batch, step, callback, dropped, timestamp)
                .await?;
            if split_filter.is_none() {
                // The step ended the filter: the writes of the child no longer
                // record where the inherited batches end
                inherited = self.close_inherited_notifications_with_filter(
                    &mut batch,
                    commit_offset,
                    timestamp,
                )?;
            }
        }
        batch.commit().await?;
        for feature in features
            .iter()
            .filter_map(|feature| feature::supported(*feature))
        {
            self.enable_feature(feature);
        }
        if step.is_some() {
            // Only once committed: the reads that find no filter must find
            // none of the records it deleted
            self.deferred_split_filter
                .replace(split_filter.map(Rc::new));
        }
        if let Some(inherited) = inherited {
            self.inherited_notifications.replace(inherited);
        }
        Ok(self.committed_checksum.get())
    }

    /// Records that the batches that a split child inherited at its last split
    /// end before the entry at `offset`, of the child's own terms, unless it
    /// recorded it already, as Go's `closeInheritedNotifications`. In a batch
    /// of its own, at `timestamp`, before the one of the entry: the batches of
    /// the entries feed the checksum, while a replica can also get the
    /// inherited notifications closed already, from a snapshot.
    async fn close_inherited_notifications(
        &self,
        offset: i64,
        timestamp: u64,
    ) -> Result<(), DbError> {
        if !split_notifications::is_open(&self.inherited_notifications.borrow()) {
            return Ok(());
        }
        let closed =
            split_notifications::closed_at(&self.inherited_notifications.borrow(), offset - 1);
        let mut batch = self.kv.write_batch();
        split_notifications::put_inherited_notifications(&mut batch, &closed, timestamp)?;
        batch.commit().await?;
        self.inherited_notifications.replace(closed);
        Ok(())
    }

    /// Adds to `batch`, of the last step of the deferred split filter at
    /// `offset`, the record that the batches that the child inherited end
    /// before it, if it hasn't written a batch of its own yet, as Go's
    /// `closeInheritedNotificationsWithFilter`. It returns the inherited
    /// notifications to keep once the batch is committed, if any.
    fn close_inherited_notifications_with_filter(
        &self,
        batch: &mut WriteBatch<'_, F>,
        offset: i64,
        timestamp: u64,
    ) -> Result<Option<split_notifications::InheritedNotifications>, DbError> {
        let inherited = self.inherited_notifications.borrow();
        if !split_notifications::is_open(&inherited) {
            return Ok(None);
        }
        let closed = split_notifications::closed_at(&inherited, offset - 1);
        split_notifications::put_inherited_notifications(batch, &closed, timestamp)?;
        Ok(Some(closed))
    }

    /// Reads the record that `request` asks for, and writes it to `response`:
    /// its version, its value if the request asks for it, and its key unless
    /// the comparison is EQUAL. The read leaves out the internal keys, but for
    /// EQUAL and the exact match of FLOOR (see [`Kv::get`]). `buf` is its
    /// working space.
    pub async fn get(
        &self,
        request: &GetRequestView<'_>,
        buf: &mut GetBuf,
        response: &mut GetResponse,
    ) -> Result<(), DbError> {
        let timer = self.get_latency_histo.timer(self.kv.runtime());
        self.get_counter.inc();
        add_one(&self.read_ops_total);
        let got = self.get_record(request, buf, response).await;
        timer.done();
        got
    }

    async fn get_record(
        &self,
        request: &GetRequestView<'_>,
        buf: &mut GetBuf,
        response: &mut GetResponse,
    ) -> Result<(), DbError> {
        let comparison = match request.comparison_type.as_known() {
            Some(KeyComparisonType::EQUAL) => Comparison::Equal,
            Some(KeyComparisonType::FLOOR) => Comparison::Floor,
            Some(KeyComparisonType::CEILING) => Comparison::Ceiling,
            Some(KeyComparisonType::LOWER) => Comparison::Lower,
            Some(KeyComparisonType::HIGHER) => Comparison::Higher,
            None => {
                return Err(DbError::UnsupportedComparison(
                    request.comparison_type.to_i32(),
                ));
            }
        };
        if let Some(filter) = self.deferred_split_filter() {
            return self
                .get_kept(request, comparison, &filter, buf, response)
                .await;
        }
        if !self
            .kv
            .get(request.key, comparison, IteratorOpts::NO_INTERNAL_KEYS, buf)
            .await?
        {
            set_not_found(response, None, None);
            return Ok(());
        }
        let entry = decode_entry(buf.key(), buf.value())?;
        let key = (comparison != Comparison::Equal).then_some(buf.key());
        set_found(response, key, None, &entry, request.include_value);
        Ok(())
    }

    /// The keys that `request` lists, with their values, positioned on the
    /// first. A split child that holds records it doesn't keep skips them.
    pub async fn list(&self, request: &ListRequestView<'_>) -> Result<ListIter<F>, DbError> {
        self.list_counter.inc();
        add_one(&self.read_ops_total);
        let opts = IteratorOpts {
            include_internal_keys: request.include_internal_keys,
            include_upper_bound: request.end_inclusive,
        };
        let filter = self.deferred_split_filter();
        let it = self
            .kv
            .range_scan(request.start_inclusive, request.end_exclusive, opts)
            .await?;
        Ok(ListIter {
            it: KeptRecordsIter::new(it, filter).await?,
            timer: self.list_timer(),
        })
    }

    /// The records that `request` scans, positioned on the first, as the
    /// store holds them now: the writes committed after it don't change what
    /// it returns.
    /// A split child that holds records it doesn't keep skips them, as of the
    /// filter when the scan starts.
    pub async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
    ) -> Result<RangeScanIter<F>, DbError> {
        self.range_scan_counter.inc();
        add_one(&self.read_ops_total);
        let opts = IteratorOpts {
            include_internal_keys: request.include_internal_keys,
            include_upper_bound: request.end_inclusive,
        };
        // Taken before the iterator, which holds the records of its time: the
        // filter goes once its last step deleted the records
        let filter = self.deferred_split_filter();
        let it = self
            .kv
            .range_scan(request.start_inclusive, request.end_exclusive, opts)
            .await?;
        Ok(RangeScanIter {
            it: KeptRecordsIter::new(it, filter).await?,
            // Unset is true: the clients that don't know the field want them
            include_values: request.include_values.unwrap_or(true),
            timer: self.list_timer(),
        })
    }

    /// The keys that start with `prefix` and sort before `end`, or all of
    /// them if `end` is empty, internal keys included, as the store holds them
    /// now, with the record of any key at the same point in time. The iterator
    /// is positioned with `seek_ge` or `seek_lt`.
    pub fn key_prefix_iterator(&self, prefix: &[u8], end: &[u8]) -> Result<PrefixIter<F>, DbError> {
        Ok(PrefixIter {
            it: self.kv.key_prefix_iterator(prefix, end)?,
            read_ops_total: Rc::clone(&self.read_ops_total),
            encoder: self.kv.encoder(),
            kept: None,
            get_counter: Rc::clone(&self.get_counter),
        })
    }

    /// The iterator of [`key_prefix_iterator`](Self::key_prefix_iterator), for
    /// the list of an index, as Go's `ListPrefix`: it counts as a read and as
    /// a list, whose latency it records once dropped.
    pub fn list_prefix(&self, prefix: &[u8], end: &[u8]) -> Result<ListPrefixIter<F>, DbError> {
        self.list_counter.inc();
        add_one(&self.read_ops_total);
        Ok(ListPrefixIter {
            it: self.key_prefix_iterator(prefix, end)?,
            timer: self.list_timer(),
        })
    }

    /// Makes the batches committed durable, as Go's `Flush`: the log's
    /// trimming flushes the database before it removes the entries that the
    /// database applied.
    pub async fn flush(&self) -> Result<(), DbError> {
        self.kv.flush().await
    }

    /// Takes a snapshot of the database's files, which a leader sends to a
    /// follower, as Go's `Snapshot`: see [`Kv::snapshot`].
    ///
    /// # Errors
    ///
    /// Those of [`Kv::snapshot`].
    pub async fn snapshot(&self) -> Result<Snapshot<F>, DbError> {
        self.kv.snapshot().await
    }

    /// The offset of the last log entry that the database applied, or
    /// [`INVALID_OFFSET`] if it applied none.
    pub async fn read_commit_offset(&self) -> Result<i64, DbError> {
        let offset = read_number(&*self.kv, COMMIT_OFFSET_KEY, &mut GetBuf::new()).await?;
        Ok(offset.unwrap_or(INVALID_OFFSET))
    }

    /// A waiter of the last key of `sequence`, as Go's `GetSequenceUpdates`:
    /// it gets the last key that the database holds, if any, then the key of
    /// every write that commits one.
    pub async fn get_sequence_updates(&self, sequence: &[u8]) -> Result<SequenceWaiter, DbError> {
        self.get_sequence_updates_counter.inc();
        // Registered before the read, as in Go: a write that commits during
        // the read gives the waiter its key, which the read's doesn't override
        let waiter = self.sequence_waiters.register(sequence);
        let mut key = Vec::new();
        if sequences::read_last_key(&self.kv, sequence, &mut key).await? {
            waiter.offer_read(&key);
        }
        Ok(waiter)
    }

    /// A reader of the notification batches from offset `start` on, which
    /// waits for them apart from the database, and reads them with
    /// [`Db::read_next_notifications`]. A negative offset reads from the first
    /// batch retained, like 0. The first reader makes the writes cache their
    /// batches for the readers, as Go's first read does.
    pub fn notifications_reader(&self, start: i64) -> NotificationsReader {
        self.notifications_tracker.reader(start)
    }

    /// Reads into `batches` the next batches of `reader`, at most 100, and
    /// moves it past them, once it waited for the first one, as Go's
    /// `ReadNextNotifications` reads once it waited.
    ///
    /// Returns `false`, without any batch, when the database retains none from
    /// there on, e.g. as the retention deleted them, after moving the reader
    /// past the last batch committed: the reader waits for the next one,
    /// rather than reading again at once, busy-spinning.
    ///
    /// Fails with [`DbError::NotificationsTrimmed`] if the retention deleted
    /// batches from there on that the read would skip.
    pub async fn read_next_notifications(
        &self,
        reader: &mut NotificationsReader,
        batches: &mut NotificationBatches,
    ) -> Result<bool, DbError> {
        let read = self
            .notifications_tracker
            .read_next(&self.kv, reader, batches)
            .await?;
        // Taken after the read: a split child records where the batches it
        // inherited end before it writes a batch of its own
        let inherited = self.inherited_notifications.borrow().clone();
        split_notifications::filter(&inherited, batches)?;
        Ok(read)
    }

    /// The offset of the last notification batch that the retention deleted,
    /// or -1.
    pub fn trimmed_notifications_offset(&self) -> i64 {
        self.notifications_tracker.trimmed_offset()
    }

    fn list_timer(&self) -> ListTimer {
        let runtime = self.kv.runtime().clone();
        let start = runtime.now();
        (Rc::clone(&self.list_latency_histo), runtime, start)
    }
}

/// The latency of a list or of a scan, from its start: the histogram, the clock
/// and the start, which its iterator records once its caller drops it, as Go's
/// iterators record theirs once closed.
type ListTimer = (Rc<LatencyHistogram>, Runtime, Instant);

fn record_list((histogram, runtime, start): &ListTimer) {
    histogram.record(runtime.now() - *start);
}

/// The keys of a list, from [`Db::list`], as Go's `listIterator`: the iterator of
/// the records kept, which records the latency of the list once dropped.
#[derive(Debug)]
pub struct ListIter<F: Fs = FileFs> {
    it: KeptRecordsIter<F>,
    timer: ListTimer,
}

impl<F: Fs> Deref for ListIter<F> {
    type Target = KeptRecordsIter<F>;

    fn deref(&self) -> &KeptRecordsIter<F> {
        &self.it
    }
}

impl<F: Fs> DerefMut for ListIter<F> {
    fn deref_mut(&mut self) -> &mut KeptRecordsIter<F> {
        &mut self.it
    }
}

impl<F: Fs> Drop for ListIter<F> {
    fn drop(&mut self) {
        record_list(&self.timer);
    }
}

/// The keys of the list of an index, from [`Db::list_prefix`], as Go's
/// `listPrefixIterator`: a [`PrefixIter`] that records the latency of the list
/// once dropped.
#[derive(Debug)]
pub struct ListPrefixIter<F: Fs = FileFs> {
    it: PrefixIter<F>,
    timer: ListTimer,
}

impl<F: Fs> Deref for ListPrefixIter<F> {
    type Target = PrefixIter<F>;

    fn deref(&self) -> &PrefixIter<F> {
        &self.it
    }
}

impl<F: Fs> DerefMut for ListPrefixIter<F> {
    fn deref_mut(&mut self) -> &mut PrefixIter<F> {
        &mut self.it
    }
}

impl<F: Fs> Drop for ListPrefixIter<F> {
    fn drop(&mut self) {
        record_list(&self.timer);
    }
}

/// The records of a range scan, from [`Db::range_scan`]. A method that moves
/// it returns whether it is on a record: it is on none past the end of the
/// range, and after an error.
#[derive(Debug)]
pub struct RangeScanIter<F: Fs = FileFs> {
    it: KeptRecordsIter<F>,
    include_values: bool,
    timer: ListTimer,
}

impl<F: Fs> Drop for RangeScanIter<F> {
    fn drop(&mut self) {
        record_list(&self.timer);
    }
}

impl<F: Fs> RangeScanIter<F> {
    /// Whether it is on a record.
    pub fn is_valid(&self) -> bool {
        self.it.is_valid()
    }

    /// Moves to the next record.
    pub async fn next(&mut self) -> Result<bool, DbError> {
        self.it.next().await
    }

    /// Writes the record it is on to `response`: its key, its version, and
    /// its value unless the scan leaves the values out. A notification batch,
    /// which is not an entry, is written as it is stored, with the version of
    /// an empty entry.
    ///
    /// # Panics
    ///
    /// If the iterator is on no record.
    pub fn record(&self, response: &mut GetResponse) -> Result<(), DbError> {
        let (key, value) = (self.it.key(), self.it.value());
        let entry = if key.starts_with(SCANNED_AS_STORED_PREFIX) {
            StorageEntryView {
                value,
                ..Default::default()
            }
        } else {
            decode_entry(key, value)?
        };
        set_found(response, Some(key), None, &entry, self.include_values);
        Ok(())
    }
}

/// The keys that start with a prefix, from [`Db::key_prefix_iterator`], which
/// also reads the records as the store held them when the iterator was made:
/// the reads of an index find the records of its entries at the same point in
/// time as the entries. A method that moves it returns whether it is on a key.
#[derive(Debug)]
pub struct PrefixIter<F: Fs = FileFs> {
    it: kvstore::PrefixIter<F>,
    read_ops_total: Rc<Cell<u64>>,
    encoder: Encoder,
    /// The deferred filter of a split child, whose entries of the records it
    /// doesn't keep the moves skip, up to the encoding of an end, if not
    /// empty, from which they skip none (see [`PrefixIter::keep_index_entries`]).
    kept: Option<(Rc<DeferredSplitFilter>, Vec<u8>)>,
    /// The database's, which the reads of records count in, as Go's
    /// `prefixIterator` does.
    get_counter: Rc<Counter>,
}

impl<F: Fs> PrefixIter<F> {
    /// Makes the moves skip the entries of the secondary indexes that a split
    /// child with `filter` doesn't keep (see [`PrefixIter::keeps_index_entry`]),
    /// but those from `end` on, if not empty, which the reads of an index
    /// don't go past, as Go's `keptIndexEntries`. Without a filter, it skips
    /// none. It doesn't move.
    pub fn keep_index_entries(&mut self, filter: Option<Rc<DeferredSplitFilter>>, end: &[u8]) {
        self.kept = filter.map(|filter| {
            let mut buf = Vec::new();
            let encoded = if end.is_empty() {
                Vec::new()
            } else {
                self.encoder.encode(end, &mut buf).to_vec()
            };
            (filter, encoded)
        });
    }

    /// Whether a split child with `filter` keeps the entry of a secondary
    /// index at `index_key`, at the point in time of the iterator, as Go's
    /// `KeepsIndexEntry`: it keeps the record of the entry, and the record has
    /// the entry. A key that is no entry is kept: the reads of the index
    /// handle it.
    pub async fn keeps_index_entry(
        &mut self,
        filter: &DeferredSplitFilter,
        index_key: &[u8],
    ) -> Result<bool, DbError> {
        let mut primary_key = Vec::new();
        let Ok(Some(_)) =
            crate::controller::lead::parse_secondary_index_key(index_key, &mut primary_key)
        else {
            return Ok(true);
        };
        let value = self.it.lookup(&primary_key).await?;
        Ok(split_deferred_filter::keeps_index_entry(
            filter,
            index_key,
            &primary_key,
            value,
        ))
    }

    /// Moves forward, or backward, until an entry that the split child keeps,
    /// or the end of the kept entries, and returns whether it is on a key.
    async fn skip(&mut self, forward: bool) -> Result<bool, DbError> {
        let Some((filter, end)) = self.kept.take() else {
            return Ok(self.it.is_valid());
        };
        let skipped = self.skip_with(&filter, &end, forward).await;
        self.kept = Some((filter, end));
        skipped
    }

    async fn skip_with(
        &mut self,
        filter: &DeferredSplitFilter,
        end: &[u8],
        forward: bool,
    ) -> Result<bool, DbError> {
        let mut encoded = Vec::new();
        while self.it.is_valid() {
            let key = self.it.key().to_vec();
            if !end.is_empty() && self.encoder.encode(&key, &mut encoded) >= end {
                return Ok(true);
            }
            if self.keeps_index_entry(filter, &key).await? {
                return Ok(true);
            }
            if forward {
                self.it.next().await?;
            } else {
                self.it.prev().await?;
            }
        }
        Ok(false)
    }

    /// Whether it is on a key.
    pub fn is_valid(&self) -> bool {
        self.it.is_valid()
    }

    /// The key it is on.
    pub fn key(&self) -> &[u8] {
        self.it.key()
    }

    /// Moves to the next key with the prefix.
    pub async fn next(&mut self) -> Result<bool, DbError> {
        self.it.next().await?;
        self.skip(true).await
    }

    /// Moves to the previous key with the prefix.
    pub async fn prev(&mut self) -> Result<bool, DbError> {
        self.it.prev().await?;
        self.skip(false).await
    }

    /// Moves to the first key with the prefix at or after `key`.
    pub async fn seek_ge(&mut self, key: &[u8]) -> Result<bool, DbError> {
        self.it.seek_ge(key).await?;
        self.skip(true).await
    }

    /// Moves to the last key with the prefix before `key`.
    pub async fn seek_lt(&mut self, key: &[u8]) -> Result<bool, DbError> {
        self.it.seek_lt(key).await?;
        self.skip(false).await
    }

    /// Writes to `response` the record at `key`, wherever it sorts, as a get
    /// with EQUAL finds it at the point in time of the iterator, for the entry
    /// of an index at `secondary_key` that points to it: its version, and its
    /// value if `include_value`, or KEY_NOT_FOUND, with `key` and
    /// `secondary_key` either way, as Go's reads of an index return it. The
    /// iterator stays where it is.
    pub async fn record(
        &mut self,
        key: &[u8],
        secondary_key: &[u8],
        include_value: bool,
        response: &mut GetResponse,
    ) -> Result<(), DbError> {
        add_one(&self.read_ops_total);
        self.get_counter.inc();
        match self.it.lookup(key).await? {
            Some(value) => {
                let entry = decode_entry(key, value)?;
                set_found(
                    response,
                    Some(key),
                    Some(secondary_key),
                    &entry,
                    include_value,
                );
            }
            None => set_not_found(response, Some(key), Some(secondary_key)),
        }
        Ok(())
    }
}

/// A write request being applied to its batch.
struct Write<'w, 'b, F: Fs, C> {
    batch: &'w mut WriteBatch<'b, F>,
    scratch: &'w mut Scratch,
    features: Features,
    /// The version id of the last put: the next put has the one after it.
    version_id: i64,
    timestamp: u64,
    callback: &'w mut C,
    /// Whether a range deletion of internal keys deleted notification
    /// batches, which can't stay cached.
    records_deleted: bool,
    /// The deferred filter of a split child, for the writes of its own terms.
    split_filter: Option<&'w DeferredSplitFilter>,
}

/// The kinds of operations of a write request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    Put,
    Delete,
    DeleteRange,
}

impl<F: Fs, C: UpdateCallback> Write<'_, '_, F, C> {
    /// Applies the operations of `request`, and writes the response of each
    /// to `response`.
    async fn apply(
        &mut self,
        mut request: WriteRequestView<'_>,
        response: &mut WriteResponse,
    ) -> Result<(), DbError> {
        let puts = request.puts.as_mut_vec();
        let deletes = &request.deletes;
        let ranges = &request.delete_ranges;
        response.puts.resize_with(puts.len(), Default::default);
        response
            .deletes
            .resize_with(deletes.len(), Default::default);
        response
            .delete_ranges
            .resize_with(ranges.len(), Default::default);
        let ordered = self.features.contains(Feature::FEATURE_ORDERED_WRITES);
        let (mut p, mut d, mut r) = (0, 0, 0);
        while let Some(op) = next_op(
            ordered,
            puts.get(p).map(|put| put.op_index),
            deletes.get(d).map(|delete| delete.op_index),
            ranges.get(r).map(|range| range.op_index),
        ) {
            match op {
                Op::Put => {
                    // The entry takes the put's secondary indexes
                    let put = std::mem::take(&mut puts[p]);
                    self.put(put, &mut response.puts[p]).await?;
                    p += 1;
                }
                Op::Delete => {
                    self.delete(&deletes[d], &mut response.deletes[d]).await?;
                    d += 1;
                }
                Op::DeleteRange => {
                    self.delete_range(&ranges[r], &mut response.delete_ranges[r])
                        .await?;
                    r += 1;
                }
            }
        }
        Ok(())
    }

    /// The entry of the record at `key`, `value`, that a write of a split
    /// child's own terms found, or `None` if the child doesn't keep the
    /// record, as Go's `filterEntry`: it then drops the record, with its
    /// secondary index entries and its shadow key, and without a notification,
    /// as for the write the record doesn't exist. An entry that doesn't decode
    /// is left to the write, which fails on it.
    async fn filter_entry(
        &mut self,
        key: &[u8],
        value: Option<Vec<u8>>,
    ) -> Result<Option<Vec<u8>>, DbError> {
        let (Some(filter), Some(bytes)) = (self.split_filter, value.as_deref()) else {
            return Ok(value);
        };
        let Ok(entry) = decode_entry(key, bytes) else {
            return Ok(value);
        };
        if filter.keeps(key, &entry) {
            return Ok(value);
        }
        self.callback
            .on_delete(
                self.batch,
                &mut self.scratch.dropped,
                key,
                &entry,
                self.features,
            )
            .await?;
        self.batch.delete(key)?;
        Ok(None)
    }

    /// Applies `put`.
    async fn put(
        &mut self,
        mut put: PutRequestView<'_>,
        response: &mut PutResponse,
    ) -> Result<(), DbError> {
        let status = self.callback.validate_put(&put, self.features);
        if status != Status::OK {
            fail_put(response, status);
            return Ok(());
        }

        // A sequential put generates its key, which no record has: it never
        // reads one
        let sequential = !put.sequence_key_delta.is_empty();
        let existing = if sequential {
            let key = &mut self.scratch.key;
            match sequences::generate_key(self.batch, &put, self.features, key).await {
                Ok(()) => None,
                Err(SequenceError::BadVersion) => {
                    fail_put(response, Status::UNEXPECTED_VERSION_ID);
                    return Ok(());
                }
                // Only this put fails, rather than the whole request
                Err(SequenceError::InvalidSequentialKey(_))
                    if self
                        .features
                        .contains(Feature::FEATURE_SEQUENCE_KEY_VALIDATION) =>
                {
                    fail_put(response, Status::INVALID_ARGUMENT);
                    return Ok(());
                }
                Err(SequenceError::InvalidSequentialKey(reason)) => {
                    return Err(DbError::WriteRejected(Rejection::InvalidSequentialKey(
                        reason,
                    )));
                }
                Err(SequenceError::Store(e)) => return Err(e),
            }
        } else {
            let existing = self.batch.get(put.key).await?;
            self.filter_entry(put.key, existing).await?
        };
        let key: &[u8] = if sequential {
            &self.scratch.key
        } else {
            put.key
        };
        let existing = existing
            .as_deref()
            .map(|value| decode_record(key, value))
            .transpose()?;
        if !sequential && !has_expected_version(existing.as_ref(), put.expected_version_id) {
            fail_put(response, Status::UNEXPECTED_VERSION_ID);
            return Ok(());
        }

        let status = self
            .callback
            .on_put(
                self.batch,
                &mut self.scratch.notifications,
                key,
                &put,
                existing.as_ref(),
                self.features,
            )
            .await?;
        if status != Status::OK {
            fail_put(response, status);
            return Ok(());
        }

        let version_id = put.override_version_id.unwrap_or_else(|| {
            self.version_id += 1;
            self.version_id
        });
        let modifications_count = match (put.override_modifications_count, &existing) {
            (Some(count), _) => count,
            (None, Some(existing)) => existing.modifications_count.wrapping_add(1),
            (None, None) => 0,
        };
        let creation_timestamp = existing
            .as_ref()
            .map_or(self.timestamp, |existing| existing.creation_timestamp);
        // A record that is replaced keeps its creation and the fields that
        // this version doesn't know, as in Go
        let entry = StorageEntryView {
            value: put.value,
            version_id,
            modifications_count,
            creation_timestamp,
            modification_timestamp: self.timestamp,
            session_id: put.session_id,
            client_identity: put.client_identity,
            partition_key: put.partition_key,
            secondary_indexes: std::mem::take(&mut put.secondary_indexes),
            __buffa_unknown_fields: existing
                .map(|existing| existing.__buffa_unknown_fields)
                .unwrap_or_default(),
        };
        put_entry(self.batch, &mut self.scratch.sizes, key, &entry)?;
        self.scratch
            .notifications
            .modified(key, version_id, modifications_count);

        response.status = Status::OK.into();
        let version = response.version.get_or_insert_default();
        version.version_id = version_id;
        version.modifications_count = modifications_count;
        version.created_timestamp = creation_timestamp;
        version.modified_timestamp = self.timestamp;
        version.session_id = put.session_id;
        set_bytes(&mut version.client_identity, put.client_identity);
        set_bytes(&mut response.key, sequential.then_some(key));
        if sequential {
            self.scratch.sequence_updates.push(put.key, key);
        }
        tracing::debug!(
            key = %key.escape_ascii(),
            version_id,
            modifications_count,
            created_timestamp = creation_timestamp,
            modified_timestamp = self.timestamp,
            session_id = put.session_id,
            client_identity = put
                .client_identity
                .map(|identity| tracing::field::display(identity.escape_ascii())),
            "Applied put operation"
        );
        Ok(())
    }

    /// Applies `delete`.
    async fn delete(
        &mut self,
        delete: &DeleteRequestView<'_>,
        response: &mut DeleteResponse,
    ) -> Result<(), DbError> {
        let existing = self.batch.get(delete.key).await?;
        let existing = self.filter_entry(delete.key, existing).await?;
        let existing = existing
            .as_deref()
            .map(|value| decode_record(delete.key, value))
            .transpose()?;
        let status = if !has_expected_version(existing.as_ref(), delete.expected_version_id) {
            Status::UNEXPECTED_VERSION_ID
        } else if let Some(existing) = &existing {
            let notifications = &mut self.scratch.notifications;
            self.callback
                .on_delete(
                    self.batch,
                    notifications,
                    delete.key,
                    existing,
                    self.features,
                )
                .await?;
            self.batch.delete(delete.key)?;
            notifications.deleted(delete.key);
            tracing::debug!(key = %delete.key.escape_ascii(), "Applied delete operation");
            Status::OK
        } else {
            Status::KEY_NOT_FOUND
        };
        response.status = status.into();
        Ok(())
    }

    /// Applies `range`.
    ///
    /// With `FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS`, a range covers either
    /// regular keys or internal keys: one that covers both gets
    /// INVALID_ARGUMENT, before the callbacks run and before its notification.
    /// A range of internal keys deletes the notification batches without
    /// reading them, since they are not storage entries. Each replica trims
    /// them when it wants, so the batches in the range differ from one replica
    /// to the next: the range is deleted with a range deletion, whatever its
    /// size, since a deletion of each would make the batches, and the
    /// checksum, differ too.
    async fn delete_range(
        &mut self,
        range: &DeleteRangeRequestView<'_>,
        response: &mut DeleteRangeResponse,
    ) -> Result<(), DbError> {
        let start = range.start_inclusive;
        let mut end = range.end_exclusive;
        let mut internal_keys = false;
        if self
            .features
            .contains(Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS)
        {
            if end.is_empty() {
                // A range without an end stops before the internal keys, which
                // sort at or after their prefix with either key encoding. Every
                // regular key sorts before it, but for the natural keys that
                // start with 0xff bytes, which are not valid UTF-8
                end = INTERNAL_KEY_PREFIX;
            }
            let (internal, regular) = self.batch.range_overlaps(start, end);
            if internal && regular {
                response.status = Status::INVALID_ARGUMENT.into();
                return Ok(());
            }
            internal_keys = internal;
        }

        let Scratch {
            notifications,
            range_keys,
            range_key_ends,
            ..
        } = &mut *self.scratch;
        // The notification keeps the end of the request, even an empty one
        // (see Notifications::deleted_range): the end of the scan, the
        // internal key prefix, would read as another range, since the clients
        // don't sort the internal keys after the others
        notifications.deleted_range(start, range.end_exclusive);

        range_keys.clear();
        range_key_ends.clear();
        let mut count = 0;
        let mut it = self.batch.range_scan(start, end).await?;
        while it.is_valid() {
            let key = it.key();
            if internal_keys && key.starts_with(NOTIFICATIONS_PREFIX) {
                self.records_deleted = true;
            } else {
                count += 1;
                if count <= DELETE_RANGE_THRESHOLD {
                    range_keys.extend_from_slice(key);
                    range_key_ends.push(range_keys.len());
                }
                let entry = decode_record(key, it.value())?;
                self.callback
                    .on_delete(self.batch, notifications, key, &entry, self.features)
                    .await?;
            }
            it.next().await?;
        }

        if internal_keys || count > DELETE_RANGE_THRESHOLD {
            self.batch.delete_range(start, end)?;
        } else {
            let mut key_start = 0;
            for &key_end in range_key_ends.iter() {
                self.batch.delete(&range_keys[key_start..key_end])?;
                key_start = key_end;
            }
        }
        tracing::debug!(
            key_start = %start.escape_ascii(),
            key_end = %end.escape_ascii(),
            "Applied delete range operation"
        );
        response.status = Status::OK.into();
        Ok(())
    }
}

/// The kind of the next operation to apply, given the `op_index` of the next
/// operation of each kind, if there is one: with `ordered`, the one of the
/// lowest index, with ties going to the puts, then the deletions, otherwise
/// all the puts, then the deletions, then the range deletions. The operations
/// without an index all tie, which keeps them in the second order.
fn next_op(ordered: bool, put: Option<u32>, delete: Option<u32>, range: Option<u32>) -> Option<Op> {
    let mut next: Option<(Op, u32)> = None;
    for (op, index) in [
        (Op::Put, put),
        (Op::Delete, delete),
        (Op::DeleteRange, range),
    ] {
        if let Some(index) = index
            && next.is_none_or(|(_, lowest)| ordered && index < lowest)
        {
            next = Some((op, index));
        }
    }
    next.map(|(op, _)| op)
}

/// Whether the record at the key of a write, whose entry is `existing` if it
/// has one, has the version id that the write expects, if it expects one: -1
/// expects no record.
fn has_expected_version(existing: Option<&StorageEntryView<'_>>, expected: Option<i64>) -> bool {
    match (existing, expected) {
        (_, None) => true,
        (None, Some(expected)) => expected == -1,
        (Some(existing), Some(expected)) => existing.version_id == expected,
    }
}

/// Fails a put with `status`: it has no version, nor key.
fn fail_put(response: &mut PutResponse, status: Status) {
    response.status = status.into();
    response.version = MessageField::none();
    response.key = None;
}

/// Writes to `response` that a read found the record whose entry is `entry`:
/// the version of the entry, its value if `include_value`, and the `key` and
/// the `secondary_key` that the response returns, if any.
fn set_found(
    response: &mut GetResponse,
    key: Option<&[u8]>,
    secondary_key: Option<&[u8]>,
    entry: &StorageEntryView<'_>,
    include_value: bool,
) {
    response.status = Status::OK.into();
    let version = response.version.get_or_insert_default();
    version.version_id = entry.version_id;
    version.modifications_count = entry.modifications_count;
    version.created_timestamp = entry.creation_timestamp;
    version.modified_timestamp = entry.modification_timestamp;
    version.session_id = entry.session_id;
    set_bytes(&mut version.client_identity, entry.client_identity);
    set_bytes(&mut response.value, include_value.then_some(entry.value));
    set_bytes(&mut response.key, key);
    set_bytes(&mut response.secondary_index_key, secondary_key);
}

/// Writes to `response` that a read found no record, with the `key` and the
/// `secondary_key` that the response returns all the same, if any.
pub(crate) fn set_not_found(
    response: &mut GetResponse,
    key: Option<&[u8]>,
    secondary_key: Option<&[u8]>,
) {
    response.status = Status::KEY_NOT_FOUND.into();
    response.version = MessageField::none();
    response.value = None;
    set_bytes(&mut response.key, key);
    set_bytes(&mut response.secondary_index_key, secondary_key);
}

/// Sets `field` to a copy of `value`, in the room that it has.
fn set_bytes(field: &mut Option<Vec<u8>>, value: Option<&[u8]>) {
    match value {
        Some(value) => {
            let field = field.get_or_insert_default();
            field.clear();
            field.extend_from_slice(value);
        }
        None => *field = None,
    }
}

/// Puts `entry` in `key`, encoded into the batch.
fn put_entry<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    sizes: &mut SizeCache,
    key: &[u8],
    entry: &StorageEntryView<'_>,
) -> Result<(), DbError> {
    sizes.clear();
    let len = entry.compute_size(sizes) as usize;
    batch.put_with(key, len, |mut buf| entry.write_to(sizes, &mut buf))
}

/// Puts in `key` the record of `value`, as the database records its own: with
/// the version id of no put, and created at `timestamp`.
fn put_internal<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    sizes: &mut SizeCache,
    key: &[u8],
    value: &[u8],
    timestamp: u64,
) -> Result<(), DbError> {
    let entry = StorageEntryView {
        value,
        version_id: INVALID_OFFSET,
        creation_timestamp: timestamp,
        modification_timestamp: timestamp,
        ..Default::default()
    };
    put_entry(batch, sizes, key, &entry)
}

/// Puts in `key` the record of `number`, in ASCII, as the database records its
/// own numbers.
fn put_number<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    sizes: &mut SizeCache,
    key: &[u8],
    number: i64,
    timestamp: u64,
) -> Result<(), DbError> {
    // The longest is i64::MIN, of 20 bytes
    let mut ascii = [0; 20];
    let mut rest = &mut ascii[..];
    write!(rest, "{number}").expect("20 bytes take any i64");
    let len = 20 - rest.len();
    put_internal(batch, sizes, key, &ascii[..len], timestamp)
}

/// What a number is read from, as Go's `pointReader`: the store of a shard,
/// or the files of a checkpoint.
trait PointReader {
    /// Reads the value of `key` into `buf`, and returns whether there is one.
    async fn get_equal(&self, key: &[u8], buf: &mut GetBuf) -> Result<bool, DbError>;
}

impl<F: Fs> PointReader for Kv<F> {
    async fn get_equal(&self, key: &[u8], buf: &mut GetBuf) -> Result<bool, DbError> {
        self.get(key, Comparison::Equal, IteratorOpts::NO_INTERNAL_KEYS, buf)
            .await
    }
}

impl<F: Fs> PointReader for SnapshotReader<F> {
    async fn get_equal(&self, key: &[u8], buf: &mut GetBuf) -> Result<bool, DbError> {
        self.get(key, Comparison::Equal, buf).await
    }
}

/// The number that the database recorded in `key`, in ASCII, or `None` if it
/// recorded none. Go reads it with `Sscanf`, which also takes the spaces
/// before it and ignores what follows it, neither of which the database
/// writes.
async fn read_number(
    kv: &impl PointReader,
    key: &'static [u8],
    buf: &mut GetBuf,
) -> Result<Option<i64>, DbError> {
    if !kv.get_equal(key, buf).await? {
        return Ok(None);
    }
    let entry = decode_entry(key, buf.value())?;
    let number = std::str::from_utf8(entry.value)
        .ok()
        .and_then(|number| number.parse().ok());
    number.map(Some).ok_or(DbError::InvalidNumber { key })
}

/// The filter of a split child that the database recorded, if any.
async fn read_split_filter<F: Fs>(
    kv: &Kv<F>,
    buf: &mut GetBuf,
) -> Result<Option<SplitFilter>, DbError> {
    if !kv.get_equal(split_filter::SPLIT_FILTER_KEY, buf).await? {
        return Ok(None);
    }
    let entry = decode_entry(split_filter::SPLIT_FILTER_KEY, buf.value())?;
    serde_json::from_slice(entry.value)
        .map(Some)
        .map_err(DbError::InvalidSplitFilter)
}

/// The features that the database records as enabled.
///
/// Fails on a feature that this binary doesn't support, whether it is a binary
/// rolled back over a database that enabled a newer feature, or the database
/// came from a snapshot: applying the entries with the feature off would
/// silently diverge from the replicas that have it.
async fn read_features<F: Fs>(kv: &Kv<F>) -> Result<Features, DbError> {
    let mut features = Features::NONE;
    // A prefix break rather than an upper bound: the bound that is safe
    // differs between the key encodings
    let mut it = kv
        .range_scan(FEATURE_FLAG_PREFIX, b"", IteratorOpts::SHOW_INTERNAL_KEYS)
        .await?;
    while it.is_valid() && it.key().starts_with(FEATURE_FLAG_PREFIX) {
        let feature = feature_of_flag(it.key()).ok_or_else(|| DbError::InvalidFeatureFlagKey {
            key: it.key().to_vec(),
        })?;
        let Some(supported) = feature::supported(feature) else {
            return Err(DbError::UnsupportedFeatures(vec![feature]));
        };
        features.insert(supported);
        it.next().await?;
    }
    Ok(features)
}

/// Writes into `key` the key of the flag of the feature `number`, which isn't
/// negative.
fn feature_flag_key(number: i32, key: &mut Vec<u8>) {
    key.clear();
    key.extend_from_slice(FEATURE_FLAG_PREFIX);
    write!(key, "{number:010}").expect("a Vec takes every write");
}

fn add_one(counter: &Cell<u64>) {
    counter.set(counter.get() + 1);
}

/// Appends `value` to `out` as Go's `%016x` formats it, in the keys of the
/// notification batches and of the sessions: 16 hexadecimal digits, or, for a
/// negative value, a sign and 15 digits of its magnitude, at least.
pub(crate) fn push_hex16(value: i64, out: &mut Vec<u8>) {
    let written = if value < 0 {
        write!(out, "-{:015x}", value.unsigned_abs())
    } else {
        write!(out, "{value:016x}")
    };
    written.expect("a Vec takes every write");
}

/// The feature whose flag has the key `key`, which ends with its number in 10
/// digits, as [`feature_flag_key`] writes it, or `None` if it ends otherwise.
fn feature_of_flag(key: &[u8]) -> Option<EnumValue<Feature>> {
    let digits = key.strip_prefix(FEATURE_FLAG_PREFIX)?;
    if digits.len() != 10 || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let number: i32 = std::str::from_utf8(digits).ok()?.parse().ok()?;
    Some(EnumValue::from(number))
}

/// The entry of the record at `key`, which `value` holds.
pub(crate) fn decode_entry<'a>(
    key: &[u8],
    value: &'a [u8],
) -> Result<StorageEntryView<'a>, DbError> {
    StorageEntryView::decode_view(value).map_err(|source| DbError::CorruptedRecord {
        key: key.to_vec(),
        source,
    })
}

/// The entry of the record at `key` that a write reads. A notification batch
/// is not an entry: a write that reads one as a record is rejected, rather
/// than the record found damaged.
pub(crate) fn decode_record<'a>(
    key: &[u8],
    value: &'a [u8],
) -> Result<StorageEntryView<'a>, DbError> {
    decode_entry(key, value).map_err(|e| match e {
        DbError::CorruptedRecord { key, .. } if key.starts_with(NOTIFICATIONS_PREFIX) => {
            DbError::WriteRejected(Rejection::InvalidSystemRecord { key })
        }
        e => e,
    })
}

/// Why a write request was rejected: for its content, or for the records it
/// applies to, rather than for a failure. Every replica that applies it to
/// the same records rejects it the same way, and retrying it can't succeed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Rejection {
    /// A sequential put can't generate its key, for the reason given. With
    /// `FEATURE_SEQUENCE_KEY_VALIDATION`, it fails the put alone instead.
    InvalidSequentialKey(&'static str),
    /// The write reads the notification batch at `key` as a record, e.g. a
    /// range deletion without an end, with the natural key encoding. Each
    /// replica trims the batches when it wants: the request is only rejected
    /// where some are left.
    InvalidSystemRecord {
        /// The key of the batch.
        key: Vec<u8>,
    },
}

impl fmt::Display for Rejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Rejection::InvalidSequentialKey(reason) => {
                write!(f, "invalid sequential key: {reason}")
            }
            Rejection::InvalidSystemRecord { key } => {
                write!(
                    f,
                    "a write reads the notification record {} as a record",
                    key.escape_ascii()
                )
            }
        }
    }
}

/// An error of the database.
#[derive(Debug, thiserror::Error)]
pub enum DbError {
    /// The namespace can't name a directory of the data directory.
    #[error("{0}")]
    InvalidNamespace(#[from] InvalidNamespace),
    /// The marker of the store names no key encoding.
    #[error("unknown key encoding {name:?} in the marker of the store in {}", dir.display())]
    UnknownKeyEncoding {
        /// The directory of the store.
        dir: PathBuf,
        /// The name in the marker.
        name: String,
    },
    /// The store has no marker of its key encoding: it is in the encoding
    /// before them, which roble can't read. A Go server of 0.15 or later
    /// converts it when it opens it (D20).
    #[error(
        "the store in {} has no key encoding marker: it is in the encoding before 0.15, which a \
         Go server of 0.15 or later converts when it opens it",
        dir.display()
    )]
    LegacyEncoding {
        /// The directory of the store.
        dir: PathBuf,
    },
    /// The conversion of the store to another key encoding failed at `step`.
    #[error("failed to convert the store in {}: {step}: {source}", dir.display())]
    Conversion {
        /// The directory of the store.
        dir: PathBuf,
        /// The step of the conversion that failed, as Go names it.
        step: &'static str,
        /// Why.
        source: roble::Error,
    },
    /// The store couldn't be opened.
    #[error("failed to open the store in {}: {source}", dir.display())]
    Open {
        /// The directory of the store.
        dir: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// The store failed.
    #[error("{0}")]
    Store(#[from] roble::Error),
    /// [`Kv::seek`] with a comparison it doesn't take.
    #[error("unsupported comparison type: {0:?}")]
    UnsupportedSeek(Comparison),
    /// The record at `key` doesn't decode: it is damaged.
    #[error("the record {} doesn't decode: {source}", key.escape_ascii())]
    CorruptedRecord {
        /// The key of the record.
        key: Vec<u8>,
        /// Why it doesn't decode.
        source: DecodeError,
    },
    /// A record in which the database keeps a number, such as the commit
    /// offset, holds something else.
    #[error("the record {} holds no number", key.escape_ascii())]
    InvalidNumber {
        /// The key of the record.
        key: &'static [u8],
    },
    /// The record of the options of the term holds no options in JSON.
    #[error("the options of the term don't parse: {0}")]
    InvalidTermOptions(#[source] serde_json::Error),
    /// The record of the filter of a split child holds no filter in JSON.
    #[error("invalid split filter: {0}")]
    InvalidSplitFilter(#[source] serde_json::Error),
    /// A key of the flags of the features names no feature.
    #[error("invalid feature flag key {}", key.escape_ascii())]
    InvalidFeatureFlagKey {
        /// The key.
        key: Vec<u8>,
    },
    /// A key of the notification batches holds no offset.
    #[error("invalid notification batch key {}", key.escape_ascii())]
    InvalidNotificationKey {
        /// The key.
        key: Vec<u8>,
    },
    /// Features that this binary doesn't support, which the database enabled,
    /// or which a control request enables.
    #[error("features not supported by this binary: {0:?}")]
    UnsupportedFeatures(Vec<EnumValue<Feature>>),
    /// The record of the deferred filter of a split child holds no filter in
    /// JSON.
    #[error("invalid deferred split filter: {0}")]
    InvalidDeferredSplitFilter(#[source] serde_json::Error),
    /// The record of the notifications that a split child inherited holds
    /// none in JSON.
    #[error("invalid inherited notifications: {0}")]
    InvalidInheritedNotifications(#[source] serde_json::Error),
    /// A notification batch that a split filters doesn't decode.
    #[error("failed to deserialize notification batch: {0}")]
    CorruptedNotificationBatch(#[source] DecodeError),
    /// A control request that the database doesn't apply: an unknown one.
    #[error("unsupported control request")]
    UnsupportedControlRequest,
    /// A get with a comparison type that doesn't exist.
    #[error("unsupported comparison type: {0}")]
    UnsupportedComparison(i32),
    /// The shadow key `key`, of an ephemeral record of a session that ends,
    /// doesn't unescape to the key of the record: the record can't be
    /// deleted with its session.
    #[error("invalid shadow key {}", key.escape_ascii())]
    InvalidShadowKey {
        /// The shadow key.
        key: Vec<u8>,
    },
    /// The key `key` of an entry of a secondary index doesn't hold a
    /// secondary key and the key of a record, escaped: a read of the index
    /// can't return the record of the entry.
    #[error("invalid secondary index key {}", key.escape_ascii())]
    InvalidIndexEntryKey {
        /// The key of the entry.
        key: Vec<u8>,
    },
    /// The write request was rejected, and recorded as applied, with no
    /// effect.
    #[error("write rejected: {0}")]
    WriteRejected(Rejection),
    /// A reader of the notifications waits while they are disabled.
    #[error("notifications disabled")]
    NotificationsDisabled,
    /// The retention deleted the notification batches up to offset
    /// `trimmed`, some of which a read from offset `start` would skip.
    #[error(
        "the retention deleted the notifications up to offset {trimmed}, reading from \
         offset {start}"
    )]
    NotificationsTrimmed {
        /// The offset of the last batch that the retention deleted.
        trimmed: i64,
        /// The offset that the read starts from.
        start: i64,
    },
    /// The database is closed: its readers of the notifications end.
    #[error("the database is closed")]
    Closed,
    /// A file of a snapshot isn't named as a file in the directory of the
    /// store.
    #[error("invalid snapshot chunk file name: {name:?}")]
    InvalidSnapshotFile {
        /// The name.
        name: String,
    },
    /// The chunks of a snapshot don't follow each other.
    #[error("Inconsistent snapshot: {reason}")]
    InconsistentSnapshot {
        /// What doesn't follow.
        reason: &'static str,
    },
    /// The key encoding of a snapshot that a reader opens can't be read.
    #[error("failed to read the key encoding of the snapshot at {}: {source}", path.display())]
    SnapshotKeyEncoding {
        /// The directory of the snapshot.
        path: PathBuf,
        /// Why.
        source: Box<DbError>,
    },
    /// The files of a snapshot that a reader opens hold no store.
    #[error("failed to open the snapshot at {}: {source}", path.display())]
    OpenSnapshot {
        /// The directory of the snapshot.
        path: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// A read of a snapshot reader with another comparison than `Equal`.
    #[error("a snapshot reader only supports point reads, got comparison {0:?}")]
    PointReadsOnly(Comparison),
    /// A checkpoint couldn't be read: `step` names what failed.
    #[error("failed to {step}: {source}")]
    ReadCheckpoint {
        /// What failed, such as "open the checkpoint".
        step: &'static str,
        /// Why.
        source: Box<DbError>,
    },
    /// The directory of a new snapshot holds files already, as Pebble refuses
    /// a checkpoint into a directory that exists.
    #[error("checkpoint dir {} already exists", dir.display())]
    SnapshotExists {
        /// The directory of the snapshot.
        dir: PathBuf,
    },
}

#[cfg(test)]
pub(crate) mod tests;
