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

//! The database: what it keeps from one change to the next, its open and its close.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::rc::Rc;
use std::time::{Duration, Instant, SystemTime};

use buffa::SizeCache;
use oxia_crc::Checksum;
use oxia_ds_key::compare::Encoder;
use oxia_metrics::labels_for_shard;
use oxia_proto::io::oxia::proto::v1::{HashRange, WriteResponse};
use oxia_proto::replication::{Feature, LogEntryView};
use roble::{FileFs, Fs};

use super::in_progress::InProgress;
use super::inner::{CHECKSUM_KEY, COMMIT_OFFSET_KEY, INVALID_OFFSET, Inner, LAST_VERSION_ID_KEY};
use super::internal_keys::InternalKeys;
use super::metrics::Metrics;
use super::records::{read_features, read_number};
use super::term::{Term, read_term};
use super::{Applied, DbReader};
use crate::feature::Features;
use crate::kvstore::{GetBuf, Kv};
use crate::notifications::{
    self, Notifications, TRIMMED_NOTIFICATIONS_KEY, Tracker, trimming_interval,
};
use crate::sequences::waiters::{GeneratedKeys, SequenceWaiters};
use crate::split::deferred_filter::{
    DeferredSplitFilter, read_deferred_split_filter, read_inherited_notifications,
};
use crate::split::filter::{SplitFilter, read_split_filter};
use crate::split::notifications::InheritedNotifications;
use crate::{Database, DbError, Factory};

/// The [`Database`] of a shard, on roble. A [`Factory`] opens it.
///
/// It has what only the changes need, and shares the rest with its readers.
pub struct Db<F: Fs = FileFs> {
    /// Its first reader, which has what it shares with the others.
    pub(crate) reader: DbReader<F>,
    /// The version id of the last put committed: the next put has the one after it.
    pub(super) version_id: i64,
    /// The checksum of the batches committed, or zero before the first that
    /// `FEATURE_DB_CHECKSUM` chains.
    pub(crate) checksum: Checksum,
    /// The filter of a split child, which applies the parent's entries with it.
    pub(crate) split_filter: Option<SplitFilter>,
    /// How long it keeps its notifications.
    pub(crate) notifications_retention: Duration,
    /// When the next pass over the notifications is due.
    pub(crate) next_trim: Instant,
    /// What the changes work with. It is boxed for the database to be small, as it moves from one
    /// owner to the next.
    pub(crate) scratch: Box<Scratch>,
}

/// The buffers of the changes, kept from one to the next (D39).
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

impl<F: Fs> Db<F> {
    /// Opens the database of `shard` of `namespace`: see [`Factory::open`]. It reads what the
    /// changes chain from one to the next, and the notifications are enabled as the term that it
    /// recorded says.
    pub(crate) async fn open(
        factory: &Factory<F>,
        namespace: &str,
        shard: i64,
        key_sorting: Option<Encoder>,
    ) -> Result<Self, DbError> {
        let kv = factory.new_kv(namespace, shard, key_sorting).await?;
        Db::in_store(kv, factory, namespace, shard).await
    }

    /// The database that `kv` stores, of `shard` of `namespace`.
    pub(crate) async fn in_store(
        kv: Kv<F>,
        factory: &Factory<F>,
        namespace: &str,
        shard: i64,
    ) -> Result<Self, DbError> {
        let recorded = match Recorded::read(&kv).await {
            Ok(recorded) => recorded,
            Err(error) => {
                // Not only dropped: a merge that the store has started would go on, with its lock
                let _ = kv.close().await;
                return Err(error);
            }
        };
        let Recorded {
            applied_offset,
            version_id,
            checksum,
            features,
            split_filter,
            deferred_split_filter,
            inherited_notifications,
            last_notification_offset,
            trimmed_notifications_offset,
            term,
        } = recorded;
        let labels = labels_for_shard(namespace, shard);
        let notifications_tracker = Tracker::new(
            last_notification_offset,
            trimmed_notifications_offset,
            &labels,
        );
        notifications_tracker.set_enabled(term.config.notifications_enabled);
        let inner = Inner {
            kv,
            namespace: namespace.to_owned(),
            shard,
            applied_offset: Cell::new(applied_offset),
            features: Cell::new(features),
            term: RefCell::new(term),
            notifications_tracker,
            sequence_waiters: SequenceWaiters::default(),
            in_progress: InProgress::default(),
            close_grace: factory.config.close_grace,
            read_ops_total: Cell::new(0),
            write_ops_total: Cell::new(0),
            deferred_split_filter: RefCell::new(deferred_split_filter.map(Rc::new)),
            inherited_notifications: RefCell::new(inherited_notifications),
            metrics: Metrics::new(&labels),
        };
        let retention = factory.config.notifications_retention;
        Ok(Db {
            reader: DbReader::new(inner),
            version_id,
            checksum,
            split_filter,
            notifications_retention: retention,
            next_trim: Instant::now() + trimming_interval(retention),
            scratch: Box::default(),
        })
    }

    /// Its store, once every other reader is dropped.
    async fn into_kv(self) -> Kv<F> {
        self.reader.into_inner().await.into_kv()
    }
}

/// What a database recorded in its store, which its open reads back.
struct Recorded {
    applied_offset: i64,
    version_id: i64,
    checksum: Checksum,
    features: Features,
    split_filter: Option<SplitFilter>,
    deferred_split_filter: Option<DeferredSplitFilter>,
    inherited_notifications: InheritedNotifications,
    last_notification_offset: i64,
    trimmed_notifications_offset: i64,
    term: Term,
}

impl Recorded {
    async fn read<F: Fs>(kv: &Kv<F>) -> Result<Self, DbError> {
        let mut buf = GetBuf::new();
        let applied_offset = read_number(kv, COMMIT_OFFSET_KEY, &mut buf)
            .await?
            .unwrap_or(INVALID_OFFSET);
        let version_id = read_number(kv, LAST_VERSION_ID_KEY, &mut buf)
            .await?
            .unwrap_or(INVALID_OFFSET);
        let checksum = read_number(kv, CHECKSUM_KEY, &mut buf)
            .await?
            .map_or(Checksum(0), |checksum| Checksum(checksum as u32));
        let mut features = read_features(kv).await?;
        if !checksum.is_zero() {
            features.insert(Feature::FEATURE_DB_CHECKSUM);
        }
        let split_filter = read_split_filter(kv, &mut buf).await?;
        let deferred_split_filter = read_deferred_split_filter(kv, &mut buf).await?;
        let inherited_notifications = read_inherited_notifications(kv, &mut buf).await?;
        let last_notification_offset = notifications::read_last_offset(kv, &mut buf).await?;
        let trimmed_notifications_offset = read_number(kv, TRIMMED_NOTIFICATIONS_KEY, &mut buf)
            .await?
            .unwrap_or(INVALID_OFFSET);
        let term = read_term(kv, &mut buf).await?;
        Ok(Recorded {
            applied_offset,
            version_id,
            checksum,
            features,
            split_filter,
            deferred_split_filter,
            inherited_notifications,
            last_notification_offset,
            trimmed_notifications_offset,
            term,
        })
    }
}

impl<F: Fs> fmt::Debug for Db<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Db")
            .field("reader", &self.reader)
            .finish_non_exhaustive()
    }
}

impl<F: Fs> Database for Db<F> {
    type Fs = F;
    type Reader = DbReader<F>;

    fn reader(&self) -> &DbReader<F> {
        &self.reader
    }

    async fn apply(
        &mut self,
        entry: &LogEntryView<'_>,
        range: Option<&HashRange>,
        response: Option<&mut WriteResponse>,
    ) -> Result<Applied, DbError> {
        self.apply_in_order(entry, range, response).await
    }

    async fn set_term(&mut self, term: &Term, timestamp: u64) -> Result<(), DbError> {
        self.record_term(term, timestamp).await
    }

    async fn trim_notifications(&mut self, now: SystemTime) -> Result<(), DbError> {
        let trimmed = self.trim_expired(now).await;
        self.next_trim = Instant::now() + trimming_interval(self.notifications_retention);
        trimmed
    }

    fn next_trim(&self) -> Instant {
        self.next_trim
    }

    async fn close(self) -> Result<(), DbError> {
        self.into_kv().await.close().await
    }

    async fn delete(self) -> Result<(), DbError> {
        self.into_kv().await.delete().await
    }
}

#[cfg(test)]
#[path = "../test/db/db.rs"]
mod tests;
