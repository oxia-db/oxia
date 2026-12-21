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

use std::rc::Rc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use buffa::DecodeOptions;
use oxia_proto::io::oxia::proto::v1::NotificationBatchView;
use oxia_rt::{JoinHandle, Runtime};
use roble::Fs;
use tokio::sync::{Mutex, Notify};

use super::super::kvstore::{Comparison, GetBuf, IteratorOpts, Kv};
use super::super::{Db, DbError, Scratch, put_number};
use super::{
    LAST_NOTIFICATION_KEY, NOTIFICATIONS_PREFIX, TRIMMED_NOTIFICATIONS_KEY, Tracker,
    notification_key, offset_of,
};

const MIN_NOTIFICATION_TRIMMING_INTERVAL: Duration = Duration::from_millis(500);
const MAX_NOTIFICATION_TRIMMING_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// The key of the batch at offset 0, which sorts before the keys of all the
/// others.
const FIRST_NOTIFICATION_KEY: &[u8] = b"__oxia/notifications/0000000000000000";

impl<F: Fs> Db<F> {
    /// Deletes the notification batches past their retention, as a pass of
    /// Go's trimmer: from the first batch up to the last one of a time at
    /// least `retention` before `now`, which a binary search over their
    /// offsets finds, as their times grow with them. It records the offset of
    /// that batch, from which on a read that would skip a deleted batch fails,
    /// and drops the batches from the cache.
    ///
    /// It commits a batch of its own, which the checksum doesn't chain: each
    /// replica deletes its batches at its own pace, by its own clock. It holds
    /// the writes, as a write does, so that no write comes between its reads
    /// and its commit.
    ///
    /// Fails if the store fails, or on a batch that doesn't decode, or whose
    /// key holds no offset: it deletes nothing then.
    pub async fn trim_notifications(
        &self,
        now: SystemTime,
        retention: Duration,
    ) -> Result<(), DbError> {
        trim_notifications(
            &self.kv,
            &self.scratch,
            &self.notifications_tracker,
            now,
            retention,
        )
        .await
    }
}

/// The task that trims the notification batches of a database, as Go's
/// `notificationsTrimmer`, from the open of the database to its close. It
/// holds the database only through a pass: when the database drops during
/// one, the store closes once it ends.
#[derive(Debug)]
pub(crate) struct NotificationsTrimmer {
    stop: Rc<Notify>,
    task: Option<JoinHandle<()>>,
}

impl NotificationsTrimmer {
    /// Starts trimming the batches of `kv` past `retention`, by the clock of
    /// `runtime`, every tenth of it, within 500 ms and 5 minutes.
    pub(crate) fn start<F: Fs>(
        runtime: &Runtime,
        namespace: &str,
        shard: i64,
        kv: &Rc<Kv<F>>,
        scratch: &Rc<Mutex<Scratch>>,
        tracker: &Rc<Tracker>,
        retention: Duration,
    ) -> Self {
        let interval = trimming_interval(retention);
        let stop = Rc::new(Notify::new());
        let namespace = namespace.to_owned();
        let kv = Rc::downgrade(kv);
        let scratch = Rc::downgrade(scratch);
        let tracker = Rc::downgrade(tracker);
        let runtime = runtime.clone();
        let task = runtime.clone().spawn({
            let stop = Rc::clone(&stop);
            async move {
                while runtime.timeout(interval, stop.notified()).await.is_err() {
                    let (Some(kv), Some(scratch), Some(tracker)) =
                        (kv.upgrade(), scratch.upgrade(), tracker.upgrade())
                    else {
                        return;
                    };
                    let now = runtime.system_time();
                    if let Err(error) =
                        trim_notifications(&kv, &scratch, &tracker, now, retention).await
                    {
                        tracing::warn!(
                            namespace,
                            shard,
                            %error,
                            "Failed to trim notifications"
                        );
                    }
                }
            }
        });
        NotificationsTrimmer {
            stop,
            task: Some(task),
        }
    }

    /// Stops the trimming, and waits for the pass in progress to end.
    pub(crate) async fn close(mut self) {
        self.stop.notify_one();
        let task = self.task.take().expect("the task runs until the close");
        task.await;
    }
}

impl Drop for NotificationsTrimmer {
    /// Stops the trimming: the pass in progress, if any, runs to its end
    /// rather than stopping halfway.
    fn drop(&mut self) {
        self.stop.notify_one();
        if let Some(task) = self.task.take() {
            task.detach();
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

/// A pass of [`Db::trim_notifications`] over `kv`, with `scratch` as the
/// buffers of its write, which gives `tracker` the batches it deletes.
async fn trim_notifications<F: Fs>(
    kv: &Kv<F>,
    scratch: &Mutex<Scratch>,
    tracker: &Tracker,
    now: SystemTime,
    retention: Duration,
) -> Result<(), DbError> {
    let mut scratch = scratch.lock().await;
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
    tracker.trimmed(trimmed);
    Ok(())
}

/// The offsets of the first and the last batches that `kv` stores, and the
/// time of the first one, or `None` if it stores none, as Go's `getFirstLast`
/// and `readFrom` read them.
async fn first_and_last<F: Fs>(kv: &Kv<F>) -> Result<Option<(i64, i64, u64)>, DbError> {
    let opts = IteratorOpts::SHOW_INTERNAL_KEYS;
    let first = kv
        .range_scan(FIRST_NOTIFICATION_KEY, LAST_NOTIFICATION_KEY, opts)
        .await?;
    if !first.is_valid() {
        return Ok(None);
    }
    let first_offset = batch_offset(first.key())?;
    // It finds the first batch at least: nothing deletes it in the meantime,
    // as the pass holds the database
    let last = kv
        .key_range_scan_reverse(FIRST_NOTIFICATION_KEY, LAST_NOTIFICATION_KEY, opts)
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
    let opts = IteratorOpts::SHOW_INTERNAL_KEYS;
    kv.get(key, Comparison::Ceiling, opts, buf).await?;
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
