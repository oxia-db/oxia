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

//! What a split child keeps of the data of its parent, from `split_filter.go`:
//! the filtering of the parent's snapshot, and of the write requests of the
//! parent's log entries, to the child's hash range.

use buffa::{Message, MessageView, SizeCache};
use oxia_checksum::Checksum;
use oxia_key::INTERNAL_KEY_PREFIX;
use oxia_key::hash::xxh332;
use oxia_proto::io::oxia::proto::v1::{HashRange, WriteRequestView};
use oxia_proto::proto::StorageEntryView;
use roble::Fs;
use serde::{Deserialize, Serialize};

use crate::db::term::{TERM_KEY, TERM_OPTIONS_KEY};
use crate::db::{
    CHECKSUM_KEY, COMMIT_OFFSET_KEY, FEATURE_FLAG_PREFIX, LAST_VERSION_ID_KEY, PointReader,
    decode_entry, put_internal,
};
use crate::kvstore::{GetBuf, IteratorConfig, Kv, WriteBatch};
use crate::notifications::{NOTIFICATIONS_PREFIX, decode_notification_batch};
use crate::sec_indexes::delete_entries;
use crate::session::delete_shadow_key;
use crate::{Db, DbError};

/// The key of the record of the [`SplitFilter`] of a split child.
pub(crate) const SPLIT_FILTER_KEY: &[u8] = b"__oxia/split-filter";

/// The filter commits its deletions in chunks of at most this many operations,
/// or bytes: about half of the shard goes, which in one batch would grow to
/// the scale of GBs. Nothing reads through the batch, nor the store meanwhile,
/// which is of no use if the filter fails.
const SPLIT_FILTER_MAX_BATCH_COUNT: u32 = 100_000;
const SPLIT_FILTER_MAX_BATCH_BYTES: usize = 8 * 1024 * 1024;

/// What a split child keeps of the data of its parent, as Go's `SplitFilter`:
/// the keys whose hash is in `[min_hash, max_hash]`, of the parent's snapshot
/// and of the parent's log entries, of the terms up to `parent_term`, that the
/// child applies after it. It is recorded in JSON, with Go's field names.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub(crate) struct SplitFilter {
    /// The first hash of the child's range.
    pub min_hash: u32,
    /// The last hash of the child's range, included.
    pub max_hash: u32,
    /// The term of the parent when it sent the snapshot: the child writes its
    /// own entries in the terms after it.
    pub parent_term: i64,
}

impl SplitFilter {
    /// The child's hash range.
    pub(crate) fn hash_range(&self) -> HashRange {
        HashRange {
            min: self.min_hash,
            max: self.max_hash,
            ..HashRange::default()
        }
    }
}

/// The filter of a split child that the database recorded, if any.
pub(crate) async fn read_split_filter<F: Fs>(
    kv: &Kv<F>,
    buf: &mut GetBuf,
) -> Result<Option<SplitFilter>, DbError> {
    if !kv.get_equal(SPLIT_FILTER_KEY, buf).await? {
        return Ok(None);
    }
    let entry = decode_entry(SPLIT_FILTER_KEY, buf.value())?;
    serde_json::from_slice(entry.value)
        .map(Some)
        .map_err(DbError::InvalidSplitFilter)
}

impl<F: Fs> Db<F> {
    /// Records the filter of a split child, as Go's `SetSplitFilter`, at
    /// `timestamp`, and flushes the database, which runs without the store's
    /// log: the filtering of the parent's snapshot before it, and the filter,
    /// survive a crash. The child applies the parent's entries with it, of the
    /// terms up to its parent's, however it applies them, as when it replays
    /// them after a restart.
    pub(crate) async fn set_split_filter(
        &mut self,
        filter: SplitFilter,
        timestamp: u64,
    ) -> Result<(), DbError> {
        let value = serde_json::to_vec(&filter).expect("integers serialize");
        let kv = &self.reader.inner.kv;
        let mut batch = kv.write_batch();
        put_internal(
            &mut batch,
            &mut SizeCache::new(),
            SPLIT_FILTER_KEY,
            &value,
            timestamp,
        )?;
        batch.commit().await?;
        kv.flush().await?;
        self.split_filter = Some(filter);
        Ok(())
    }

    /// Forgets the checksum of the batches committed, as Go's `ResetChecksum`,
    /// once [`filter_db_for_split`] deleted its record. The features stay.
    pub(crate) fn reset_checksum(&mut self) {
        self.checksum = Checksum(0);
    }
}

/// Deletes from `kv` the keys that don't belong to `hash_range`, as Go's
/// `FilterDBForSplit`: a split child does it with the snapshot of its parent,
/// before that is its database.
///
/// - A record goes by the hash of its partition key, or of its key without
///   one, or when its entry doesn't decode. Its secondary index entries and its
///   session shadow key go with it: one left without its record is kept.
/// - The commit offset, the last version id, the term, its configuration and
///   the features are kept, as are the sessions, which can own records on both
///   sides, and the internal keys that the filter doesn't know.
/// - The checksum goes: it no longer holds once filtered.
/// - A notification batch keeps the notifications of the keys whose hash is in
///   the range, and goes if none is: a notification doesn't carry the partition
///   key.
///
/// # Errors
///
/// Those of the store, and [`DbError::CorruptedRecord`] for a notification
/// batch that doesn't decode. A failure leaves the chunks committed before it.
pub(crate) async fn filter_db_for_split<F: Fs>(
    kv: &Kv<F>,
    hash_range: &HashRange,
) -> Result<(), DbError> {
    filter_in_chunks(
        kv,
        hash_range,
        SPLIT_FILTER_MAX_BATCH_COUNT,
        SPLIT_FILTER_MAX_BATCH_BYTES,
    )
    .await
}

/// [`filter_db_for_split`], with chunks of at most `max_count` operations or
/// `max_bytes`.
pub(super) async fn filter_in_chunks<F: Fs>(
    kv: &Kv<F>,
    hash_range: &HashRange,
    max_count: u32,
    max_bytes: usize,
) -> Result<(), DbError> {
    tracing::info!(
        hash_range_min = hash_range.min,
        hash_range_max = hash_range.max,
        "Filtering database for shard split"
    );
    // The scan reads the store as it was when it started, across the commits
    // of the chunks
    let mut it = kv
        .range_scan(b"", b"", IteratorConfig::SHOW_INTERNAL_KEYS)
        .await?;
    let mut batch = kv.write_batch();
    let mut buf = Vec::new();
    let (mut deleted_keys, mut kept_keys) = (0u64, 0u64);
    let (mut filtered_notifications, mut deleted_notifications) = (0u64, 0u64);
    let mut chunks = 1u64;
    while it.is_valid() {
        let key = it.key();
        if key.starts_with(INTERNAL_KEY_PREFIX) {
            match classify_internal_key(key, it.value(), &mut batch, hash_range)? {
                SplitAction::Delete => {
                    batch.delete(key)?;
                    deleted_keys += 1;
                }
                SplitAction::FilteredNotification => filtered_notifications += 1,
                SplitAction::DeletedNotification => {
                    deleted_notifications += 1;
                    deleted_keys += 1;
                }
                SplitAction::Keep => kept_keys += 1,
            }
        } else if filter_user_key(&mut batch, key, it.value(), hash_range, &mut buf)? {
            deleted_keys += 1;
        } else {
            kept_keys += 1;
        }
        if batch.count() >= max_count || batch.size() >= max_bytes {
            let full = std::mem::replace(&mut batch, kv.write_batch());
            full.commit().await?;
            chunks += 1;
        }
        it.next().await?;
    }
    tracing::info!(
        deleted_keys,
        kept_keys,
        filtered_notifications,
        deleted_notifications,
        chunks,
        "Split filter complete, committing"
    );
    batch.commit().await
}

/// Deletes the record at `key`, whose entry is `value`, if it falls outside
/// `hash_range`, with its internal keys, and returns whether it did.
fn filter_user_key<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    key: &[u8],
    value: &[u8],
    hash_range: &HashRange,
    buf: &mut Vec<u8>,
) -> Result<bool, DbError> {
    // An entry that doesn't decode is placed by its key, with no internal key
    let entry = StorageEntryView::decode_view(value).unwrap_or_default();
    if is_user_key_in_range(key, &entry, hash_range) {
        return Ok(false);
    }
    batch.delete(key)?;
    delete_record_internal_keys(batch, key, &entry, buf)?;
    Ok(true)
}

/// Deletes the internal keys of the record at `key`, whose entry is `entry`,
/// as the leader deletes them with the record, as Go's
/// `deleteRecordInternalKeys`: its secondary index entries, and the shadow key
/// of an ephemeral record.
pub(super) fn delete_record_internal_keys<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    key: &[u8],
    entry: &StorageEntryView<'_>,
    buf: &mut Vec<u8>,
) -> Result<(), DbError> {
    delete_entries(batch, key, &entry.secondary_indexes, buf)?;
    delete_shadow_key(batch, key, Some(entry), buf)
}

/// What the filter does with a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SplitAction {
    Keep,
    Delete,
    FilteredNotification,
    DeletedNotification,
}

fn classify_internal_key<F: Fs>(
    key: &[u8],
    value: &[u8],
    batch: &mut WriteBatch<'_, F>,
    hash_range: &HashRange,
) -> Result<SplitAction, DbError> {
    if key == COMMIT_OFFSET_KEY
        || key == LAST_VERSION_ID_KEY
        || key == TERM_KEY
        || key == TERM_OPTIONS_KEY
        || key.starts_with(FEATURE_FLAG_PREFIX)
    {
        return Ok(SplitAction::Keep);
    }
    if key == CHECKSUM_KEY {
        return Ok(SplitAction::Delete);
    }
    if key.starts_with(NOTIFICATIONS_PREFIX) {
        return filter_notification_key(key, value, batch, hash_range);
    }
    // The sessions, their shadow keys and the entries of the indexes, which go
    // with their records, and the keys that the filter doesn't know
    Ok(SplitAction::Keep)
}

/// Keeps the notifications of the batch at `key`, encoded in `value`, whose
/// key hash is in `hash_range`: it rewrites the batch without the others, or
/// deletes it if none is.
fn filter_notification_key<F: Fs>(
    key: &[u8],
    value: &[u8],
    batch: &mut WriteBatch<'_, F>,
    hash_range: &HashRange,
) -> Result<SplitAction, DbError> {
    let mut nb = decode_notification_batch(value).map_err(|source| DbError::CorruptedRecord {
        key: key.to_vec(),
        source,
    })?;
    let original = nb.notifications.len();
    nb.notifications.retain(|entry| {
        is_hash_in_range(xxh332(entry.key.as_deref().unwrap_or_default()), hash_range)
    });
    if nb.notifications.is_empty() {
        batch.delete(key)?;
        return Ok(SplitAction::DeletedNotification);
    }
    if nb.notifications.len() < original {
        batch.put(key, &nb.encode_to_vec())?;
        return Ok(SplitAction::FilteredNotification);
    }
    Ok(SplitAction::Keep)
}

/// Whether the record at `key`, whose entry is `entry`, belongs to
/// `hash_range`: by the hash of its partition key, or of its key without one.
fn is_user_key_in_range(key: &[u8], entry: &StorageEntryView<'_>, hash_range: &HashRange) -> bool {
    is_hash_in_range(xxh332(entry.partition_key.unwrap_or(key)), hash_range)
}

pub(crate) fn is_hash_in_range(hash: u32, hash_range: &HashRange) -> bool {
    hash >= hash_range.min && hash <= hash_range.max
}

/// Keeps the operations of `request` for the keys of `hash_range`, as Go's
/// `FilterWriteRequestForSplit`, or returns `None` if none remains: a split
/// child applies it in place of a write request of its parent's log.
///
/// - A put goes by the hash of its partition key, or of its key without one.
///   A put of an internal key, such as the one that creates a session, is
///   kept: both children need the sessions.
/// - A deletion without a partition key is kept: older clients routed a
///   deletion by its partition key without sending it, so a record could
///   come back. With one, even empty, it goes by its hash.
/// - The range deletions are kept.
pub(crate) fn filter_write_request_for_split<'a>(
    mut request: WriteRequestView<'a>,
    hash_range: &HashRange,
) -> Option<WriteRequestView<'a>> {
    request.puts.as_mut_vec().retain(|put| {
        put.key.starts_with(INTERNAL_KEY_PREFIX)
            || is_hash_in_range(xxh332(put.partition_key.unwrap_or(put.key)), hash_range)
    });
    request.deletes.as_mut_vec().retain(|delete| {
        delete
            .partition_key
            .is_none_or(|partition_key| is_hash_in_range(xxh332(partition_key), hash_range))
    });
    if request.puts.is_empty() && request.deletes.is_empty() && request.delete_ranges.is_empty() {
        return None;
    }
    Some(WriteRequestView {
        shard: request.shard,
        puts: request.puts,
        deletes: request.deletes,
        delete_ranges: request.delete_ranges,
        ..WriteRequestView::default()
    })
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
#[path = "../test/split/filter.rs"]
pub mod tests;
