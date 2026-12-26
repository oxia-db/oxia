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

//! The trimmer of the notifications, as Go's `notifications_trimmer.go`: a
//! task of the database runs a pass every tenth of the retention, within
//! 500 ms and 5 minutes, which deletes the notification batches past it.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use buffa::DecodeOptions;
use oxia_async::CancellationToken;
use oxia_proto::io::oxia::proto::v1::NotificationBatchView;
use roble::Fs;

use super::{
    LAST_NOTIFICATION_KEY, NOTIFICATIONS_PREFIX, TRIMMED_NOTIFICATIONS_KEY, notification_key,
    offset_of,
};
use crate::db::{Inner, put_number};
use crate::kvstore::{Comparison, GetBuf, IteratorConfig, Kv};
use crate::{DbError, WeakDbReader};

const MIN_NOTIFICATION_TRIMMING_INTERVAL: Duration = Duration::from_millis(500);
const MAX_NOTIFICATION_TRIMMING_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// The key of the batch at offset 0, which sorts before the keys of all the
/// others.
const FIRST_NOTIFICATION_KEY: &[u8] = b"__oxia/notifications/0000000000000000";

/// Trims the notifications of the database past `retention`, every tenth of it, within 500 ms and
/// 5 minutes, until `ctx` is cancelled, as Go's `notificationsTrimmer`: the task of a database, from
/// its open to its close. It keeps the database open through a pass only, which runs to its end.
pub(crate) async fn trim_periodically<F: Fs>(
    db: WeakDbReader<F>,
    ctx: CancellationToken,
    retention: Duration,
) {
    let interval = trimming_interval(retention);
    let due = async || {
        let waited = ctx.run_until_cancelled(oxia_rt::sleep(interval)).await;
        waited.and_then(|()| db.upgrade())
    };
    while let Some(db) = due().await {
        let trimmed = db.inner.trim_notifications(SystemTime::now(), retention);
        if let Err(error) = trimmed.await {
            tracing::warn!(
                namespace = db.inner.namespace,
                shard = db.inner.shard,
                %error,
                "Failed to trim notifications"
            );
        }
    }
}

/// The time between two passes over the batches of `retention`, as Go's
/// `newNotificationsTrimmer` takes it.
fn trimming_interval(retention: Duration) -> Duration {
    (retention / 10).clamp(
        MIN_NOTIFICATION_TRIMMING_INTERVAL,
        MAX_NOTIFICATION_TRIMMING_INTERVAL,
    )
}

impl<F: Fs> Inner<F> {
    /// Deletes the notification batches past their retention, as a pass of
    /// Go's trimmer: from the first batch up to the last one of a time at
    /// least `retention` before `now`, which a binary search over their
    /// offsets finds, as their times grow with them. It records the offset of
    /// that batch, from which on a read that would skip a deleted batch fails,
    /// and drops the batches from the cache.
    ///
    /// It commits a batch of its own, which the checksum doesn't chain: each
    /// replica deletes its batches at its own pace, by its own clock. It holds
    /// the changes of the database, as each of them does, so that none comes
    /// between its reads and its commit.
    ///
    /// Fails if the store fails, or on a batch that doesn't decode, or whose
    /// key holds no offset: it deletes nothing then.
    pub(crate) async fn trim_notifications(
        &self,
        now: SystemTime,
        retention: Duration,
    ) -> Result<(), DbError> {
        let mut scratch = self.scratch.lock().await;
        let kv = &self.kv;
        let Some((first, last, first_timestamp)) = first_and_last(kv).await? else {
            return Ok(());
        };
        let cutoff = now - retention;
        if retained(cutoff, first_timestamp) {
            return Ok(());
        }
        let trimmed = last_expired(kv, first, last, cutoff).await?;
        let mut lower = Vec::new();
        notification_key(first, &mut lower);
        let mut upper = Vec::new();
        notification_key(trimmed + 1, &mut upper);
        let mut batch = kv.write_batch();
        batch.delete_range(&lower, &upper)?;
        let timestamp = now
            .duration_since(UNIX_EPOCH)
            .expect("now is past the time of the first batch");
        put_number(
            &mut batch,
            &mut scratch.sizes,
            TRIMMED_NOTIFICATIONS_KEY,
            trimmed,
            timestamp.as_millis() as u64,
        )?;
        batch.commit().await?;
        self.notifications_tracker.trimmed(trimmed);
        Ok(())
    }
}

/// The offsets of the first and the last batches that `kv` stores, and the
/// time of the first one, or `None` if it stores none, as Go's `getFirstLast`
/// and `readFrom` read them.
async fn first_and_last<F: Fs>(kv: &Kv<F>) -> Result<Option<(i64, i64, u64)>, DbError> {
    let config = IteratorConfig::SHOW_INTERNAL_KEYS;
    let first = kv
        .range_scan(FIRST_NOTIFICATION_KEY, LAST_NOTIFICATION_KEY, config)
        .await?;
    if !first.is_valid() {
        return Ok(None);
    }
    let first_offset = batch_offset(first.key())?;
    // It finds the first batch at least: nothing deletes it in the meantime,
    // as the pass holds the database
    let last = kv
        .key_range_scan_reverse(FIRST_NOTIFICATION_KEY, LAST_NOTIFICATION_KEY, config)
        .await?;
    let last_offset = batch_offset(last.key())?;
    let first_timestamp = batch_timestamp(first.key(), first.value())?;
    Ok(Some((first_offset, last_offset, first_timestamp)))
}

/// The offset of the last batch from offset `first` up to `last` of a time at
/// or before `cutoff`, as Go's `binarySearch` finds it, given that the batch
/// at `first` is one: the times of the batches grow with their offsets, which
/// can have gaps.
async fn last_expired<F: Fs>(
    kv: &Kv<F>,
    mut first: i64,
    mut last: i64,
    cutoff: SystemTime,
) -> Result<i64, DbError> {
    let mut key = Vec::new();
    let mut buf = GetBuf::new();
    while first < last {
        let probe = first + (last - first + 1) / 2;
        let (offset, timestamp) = read_from(kv, probe, &mut key, &mut buf).await?;
        if offset <= last && !retained(cutoff, timestamp) {
            first = offset;
        } else {
            last = probe - 1;
        }
    }
    Ok(first)
}

/// The offset and the time of the first batch from offset `offset` on, as
/// Go's `readFrom` reads them, with `key` and `buf` as the buffers of the
/// read. There is one: the binary search reads from an offset at or before
/// the last batch, which nothing deletes in the meantime.
async fn read_from<F: Fs>(
    kv: &Kv<F>,
    offset: i64,
    key: &mut Vec<u8>,
    buf: &mut GetBuf,
) -> Result<(i64, u64), DbError> {
    notification_key(offset, key);
    let config = IteratorConfig::SHOW_INTERNAL_KEYS;
    kv.get(key, Comparison::Ceiling, config, buf).await?;
    let found = batch_offset(buf.key())?;
    Ok((found, batch_timestamp(buf.key(), buf.value())?))
}

/// The offset in `key`, the key of a batch, as [`notification_key`] writes it.
fn batch_offset(key: &[u8]) -> Result<i64, DbError> {
    key.strip_prefix(NOTIFICATIONS_PREFIX)
        .and_then(offset_of)
        .ok_or_else(|| DbError::InvalidNotificationKey { key: key.to_vec() })
}

/// The time of the batch `value` at `key`, in milliseconds since the epoch,
/// once the whole batch decodes, as Go's `UnmarshalVT` decodes it: with no
/// limit on the notifications that it carries, which Go doesn't have either.
fn batch_timestamp(key: &[u8], value: &[u8]) -> Result<u64, DbError> {
    DecodeOptions::new()
        .with_element_memory_limit(usize::MAX)
        .with_unknown_field_limit(usize::MAX)
        .decode_view::<NotificationBatchView<'_>>(value)
        .map(|batch| batch.timestamp)
        .map_err(|source| DbError::CorruptedRecord {
            key: key.to_vec(),
            source,
        })
}

/// Whether the retention that ends at `cutoff` keeps the batch of
/// `timestamp`, in milliseconds since the epoch: one of a time after it.
fn retained(cutoff: SystemTime, timestamp: u64) -> bool {
    cutoff < UNIX_EPOCH + Duration::from_millis(timestamp)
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
#[path = "../test/notifications/trimmer.rs"]
pub mod tests;
