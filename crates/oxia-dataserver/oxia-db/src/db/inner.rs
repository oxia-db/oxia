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

//! What the handles of a database share: its store, and what each change chains to the next.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use buffa::SizeCache;
use oxia_async::Tasks;
use oxia_checksum::Checksum;
use oxia_key::compare::Encoder;
use oxia_metrics::labels_for_shard;
use oxia_proto::io::oxia::proto::v1::WriteResponse;
use oxia_proto::replication::Feature;
use roble::Fs;
use tokio::sync::Mutex;

use super::internal_keys::InternalKeys;
use super::metrics::Metrics;
use super::records::{read_features, read_number};
use super::term::{Term, read_term};
use crate::feature::Features;
use crate::kvstore::{GetBuf, Kv};
use crate::notifications::{Notifications, TRIMMED_NOTIFICATIONS_KEY, Tracker};
use crate::sequences::waiters::{GeneratedKeys, SequenceWaiters};
use crate::split::deferred_filter::{self, DeferredSplitFilter};
use crate::split::filter::{SplitFilter, read_split_filter};
use crate::split::notifications::InheritedNotifications;
use crate::{DbError, Factory, notifications};

/// The statistics of a database.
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

/// The target of the logs of the operations and of the statistics, which the
/// filters on them name: the crate, whichever file they are in.
pub(super) const LOG_TARGET: &str = "oxia_db";

/// The offset of no log entry: the last applied to a database that applied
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
pub(crate) const DELETE_RANGE_THRESHOLD: usize = 100;

/// The start of the keys whose records a range scan returns as they are
/// stored: the notification batches, which are not entries. Without the slash
/// that ends the keys of the batches, as Go's range scan matches them.
pub(super) const SCANNED_AS_STORED_PREFIX: &[u8] = b"__oxia/notifications";

/// The database of a shard: its records, and what each change chains to the
/// next.
///
/// [`write`](Self::write) makes one change at a time. The reads go through the
/// same shared reference meanwhile: one that runs while a change waits on the
/// store sees the records as they were before it.
#[derive(Debug)]
pub(crate) struct Inner<F: Fs> {
    pub(crate) kv: Kv<F>,
    pub(crate) namespace: String,
    pub(crate) shard: i64,
    /// The offset of the last entry applied, or [`INVALID_OFFSET`]: the next
    /// one is at the offset after it. [`Inner::write`] owns it, and sets it once
    /// an entry is applied, holding `scratch`; the others only get it. A `Cell`,
    /// as the database is used from one thread.
    pub(super) applied_offset: Cell<i64>,
    /// The version id of the last put committed: the next put has the one
    /// after it. Owned as `applied_offset`, and set once a batch commits.
    pub(super) committed_version_id: Cell<i64>,
    /// The checksum of the batches committed, or zero before the first that
    /// `FEATURE_DB_CHECKSUM` chains. Owned as `committed_version_id`.
    pub(crate) committed_checksum: Cell<Checksum>,
    /// The features enabled. Owned as `committed_version_id`.
    pub(crate) features: Cell<Features>,
    /// The term recorded last. Owned as `committed_version_id`, and set once the store has made it
    /// durable.
    pub(crate) term: RefCell<Term>,
    /// The tracker of the notification batches: the writes give it the batches
    /// they commit, and it ends the readers when it drops, with the database.
    pub(crate) notifications_tracker: Tracker,
    /// What the changes work with, kept from one to the next (D39). Whoever
    /// holds it is the only one that changes the database: a call of
    /// [`Inner::write`], or a pass of the trimmer of the notifications. No read
    /// takes it.
    pub(crate) scratch: Mutex<Scratch>,
    /// The waiters of the sequences: the writes give them the keys they commit,
    /// and they end when it drops, with the database. Each waiter borrows them,
    /// from the task that waits on it, until it drops.
    pub(super) sequence_waiters: SequenceWaiters,
    /// The reads of the database, as Go's `readOpsTotal`: the gets, the lists, the
    /// range scans, and the records that the iterators of a prefix read.
    pub(super) read_ops_total: Cell<u64>,
    /// The operations of the writes applied, as Go's `writeOpsTotal`.
    pub(super) write_ops_total: Cell<u64>,
    /// The filter of a split child, which applies the parent's entries with it.
    /// Owned as `committed_version_id`.
    pub(crate) split_filter: Cell<Option<SplitFilter>>,
    /// The deferred filter of a split child that still holds records outside
    /// its hash range: its reads and its own writes skip them. Owned as
    /// `committed_version_id`: the split sets it, and each of its steps
    /// replaces it. A read takes it before it reads the store, and keeps it.
    pub(crate) deferred_split_filter: RefCell<Option<Rc<DeferredSplitFilter>>>,
    /// The notification batches that a split child inherited, or none. Owned
    /// as `deferred_split_filter`, and replaced by the writes that close them;
    /// the readers of the notifications take a copy.
    pub(crate) inherited_notifications: RefCell<InheritedNotifications>,
    pub(super) metrics: Metrics,
    /// Its tasks: the trimmer of the notifications. Dropped, they are cancelled.
    pub(super) tasks: Tasks,
}

/// The buffers of the changes.
#[derive(Debug, Default)]
pub(crate) struct Scratch {
    /// The response of an entry that nobody waits for.
    pub(super) response: WriteResponse,
    pub(crate) internal_keys: InternalKeys,
    pub(super) notifications: Notifications,
    /// The key that a sequence generated.
    pub(super) key: Vec<u8>,
    /// The keys that a range deletion deletes one by one, one after the
    /// other, and where each ends.
    pub(super) range_keys: Vec<u8>,
    pub(super) range_key_ends: Vec<usize>,
    /// The keys that the sequential puts generated, for the waiters of their
    /// sequences once the write commits.
    pub(super) generated_keys: GeneratedKeys,
    /// The sizes of the messages of an entry, as it is encoded.
    pub(crate) sizes: SizeCache,
    /// Takes the notifications of the records that a split child drops as it doesn't keep them:
    /// they are never enabled, as those records don't exist for its clients.
    pub(crate) dropped: Notifications,
}

impl<F: Fs> Inner<F> {
    /// Opens the database: see [`Factory::open`]. It reads what the changes chain from one to the
    /// next, and the notifications are enabled as the term that it recorded says.
    pub(super) async fn open(
        factory: &Factory<F>,
        namespace: &str,
        shard: i64,
        key_sorting: Option<Encoder>,
    ) -> Result<Self, DbError> {
        // On a failure, dropping the store releases its lock, as the Go
        // database closes it: nothing is flushed or merged in it yet
        let kv = factory.new_kv(namespace, shard, key_sorting).await?;
        let mut buf = GetBuf::new();
        let applied_offset = read_number(&kv, COMMIT_OFFSET_KEY, &mut buf)
            .await?
            .unwrap_or(INVALID_OFFSET);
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
            deferred_filter::read_deferred_split_filter(&kv, &mut buf).await?;
        let inherited_notifications =
            deferred_filter::read_inherited_notifications(&kv, &mut buf).await?;
        let last_notification_offset = notifications::read_last_offset(&kv, &mut buf).await?;
        let trimmed_notifications_offset = read_number(&kv, TRIMMED_NOTIFICATIONS_KEY, &mut buf)
            .await?
            .unwrap_or(INVALID_OFFSET);
        let term = read_term(&kv, &mut buf).await?;
        let labels = labels_for_shard(namespace, shard);
        let notifications_tracker = Tracker::new(
            last_notification_offset,
            trimmed_notifications_offset,
            &labels,
        );
        notifications_tracker.set_enabled(term.options.notifications_enabled);
        Ok(Inner {
            kv,
            namespace: namespace.to_owned(),
            shard,
            applied_offset: Cell::new(applied_offset),
            committed_version_id: Cell::new(committed_version_id),
            committed_checksum: Cell::new(committed_checksum),
            features: Cell::new(features),
            term: RefCell::new(term),
            notifications_tracker,
            scratch: Mutex::default(),
            sequence_waiters: SequenceWaiters::default(),
            read_ops_total: Cell::new(0),
            write_ops_total: Cell::new(0),
            split_filter: Cell::new(split_filter),
            deferred_split_filter: RefCell::new(deferred_split_filter.map(Rc::new)),
            inherited_notifications: RefCell::new(inherited_notifications),
            metrics: Metrics::new(&labels),
            tasks: Tasks::new(factory.env.runtime.clone(), Default::default()),
        })
    }

    /// Its store. The rest is dropped, which ends the readers of its notifications and the waiters
    /// of its sequences.
    pub(super) fn into_kv(self) -> Kv<F> {
        self.kv
    }

    /// The statistics of the shard, as Go's `Stats`. It doesn't fail, as Go's, whose size Pebble
    /// tracks in memory: a size that the walk of the files can't read is 0.
    pub(super) async fn stats(&self) -> Stats {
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

    /// Enables `feature`, for the writes from now on, without recording it.
    pub(crate) fn enable_feature(&self, feature: Feature) {
        let mut features = self.features.get();
        features.insert(feature);
        self.features.set(features);
    }
}
