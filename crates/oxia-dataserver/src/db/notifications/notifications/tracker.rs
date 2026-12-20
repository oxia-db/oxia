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
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

use oxia_common::metric::{Counter, KeyValue, Unit, new_counter};
use roble::Fs;

use super::batches::NotificationBatches;
use super::notifications::{
    LAST_NOTIFICATION_KEY, MAX_READ_BATCHES, Notifications, notification_key,
    parse_notification_batch,
};
use crate::db::DbError;
use crate::db::kvstore::{IteratorOpts, Kv};
use crate::db::notifications::cache::Cache;

/// The target of the logs here: that of the module before it moved into a
/// file of its own, so that the filters on it still apply.
const LOG_TARGET: &str = "oxia_dataserver::db::notifications";

/// The tracker of the notification batches, as Go's `notificationsTracker`:
/// it tells the readers which batches are committed, and caches the latest
/// ones for them.
///
/// The database owns it: its writes give it the batches that they commit, and
/// it ends the readers when the database closes or drops. Each
/// [`NotificationsReader`], held by the task that reads, borrows what the
/// tracker shares with it to wait for the batches, and to leave. The tasks of
/// a shard run one at a time, on its core, and none of them holds a borrow
/// across a wait: they need no lock.
#[derive(Debug)]
pub(in crate::db) struct Tracker {
    shared: Rc<Shared>,
    /// The offset of the last batch that the retention deleted, or -1: a
    /// reader past it misses none.
    trimmed_offset: Cell<i64>,
    /// The cache, from the first reader on: until then, which is forever on a
    /// follower, the commits copy no batch.
    pub(super) cache: RefCell<Option<Cache>>,
    read_counter: Counter,
    read_batch_counter: Counter,
    read_bytes_counter: Counter,
}

/// What the tracker shares with its readers.
#[derive(Debug)]
struct Shared {
    /// Whether the notifications are enabled: the writes record none
    /// otherwise, and the readers fail.
    enabled: Cell<bool>,
    /// The offset of the last batch committed, or -1.
    last_offset: Cell<i64>,
    /// Whether the database closed: the readers fail.
    closed: Cell<bool>,
    /// The task of each reader, while it waits, in the order the readers came:
    /// a simulation wakes them in the same order at every run.
    readers: RefCell<Vec<Rc<RefCell<Option<Waker>>>>>,
}

impl Shared {
    /// Wakes the readers that wait, to check again what they wait for.
    fn wake_readers(&self) {
        for slot in self.readers.borrow().iter() {
            let waker = slot.borrow_mut().take();
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }
}

impl Tracker {
    /// A tracker of the batches up to `last_offset`, the offset of the last
    /// one stored, or -1, of which the retention deleted the ones up to
    /// `trimmed_offset`, or none if it is -1.
    pub(in crate::db) fn new(last_offset: i64, trimmed_offset: i64, labels: &[KeyValue]) -> Self {
        Tracker {
            read_counter: new_counter(
                "oxia_server_notifications_read_count",
                "The total number of notifications",
                Unit::NONE,
                labels,
            ),
            read_batch_counter: new_counter(
                "oxia_server_notifications_read_batches_count",
                "The total number of notification batches",
                Unit::NONE,
                labels,
            ),
            read_bytes_counter: new_counter(
                "oxia_server_notifications_read",
                "The total size in bytes of notifications reads",
                Unit::BYTES,
                labels,
            ),
            shared: Rc::new(Shared {
                enabled: Cell::new(true),
                last_offset: Cell::new(last_offset),
                closed: Cell::new(false),
                readers: RefCell::default(),
            }),
            trimmed_offset: Cell::new(trimmed_offset),
            cache: RefCell::default(),
        }
    }

    /// Whether the notifications are enabled.
    pub(in crate::db) fn enabled(&self) -> bool {
        self.shared.enabled.get()
    }

    /// Enables or disables the notifications. A reader that waits keeps
    /// waiting.
    pub(in crate::db) fn set_enabled(&self, enabled: bool) {
        self.shared.enabled.set(enabled);
    }

    /// The offset of the last batch that the retention deleted, or -1.
    pub(in crate::db) fn trimmed_offset(&self) -> i64 {
        self.trimmed_offset.get()
    }

    /// A reader of the batches from offset `start` on. The first one creates
    /// the cache, as Go's first read does: from then on, the writes cache
    /// their batches.
    pub(in crate::db) fn reader(&self, start: i64) -> NotificationsReader {
        let from = self.shared.last_offset.get() + 1;
        self.cache
            .borrow_mut()
            .get_or_insert_with(|| Cache::new(from));
        let slot = Rc::default();
        self.shared.readers.borrow_mut().push(Rc::clone(&slot));
        NotificationsReader {
            shared: Rc::clone(&self.shared),
            slot,
            next: start,
            key: Vec::new(),
        }
    }

    /// Makes the batch of `notifications`, which a write committed, visible to
    /// the readers. A write whose notifications are disabled has none.
    pub(in crate::db) fn committed(&self, notifications: &Notifications) {
        if !notifications.enabled {
            return;
        }
        let offset = notifications.offset;
        if let Some(cache) = self.cache.borrow_mut().as_mut() {
            cache.add(offset, &notifications.encoded, notifications.pending.len());
        }
        self.shared.last_offset.set(offset);
        self.shared.wake_readers();
    }

    /// Records that the retention deleted the batches up to `offset`,
    /// included, once their deletion is committed: a read that would skip
    /// them fails, and the cache drops them.
    pub(in crate::db) fn trimmed(&self, offset: i64) {
        self.trimmed_offset.set(offset);
        if let Some(cache) = self.cache.borrow_mut().as_mut() {
            cache.drop_up_to(offset);
        }
    }

    /// Drops the cached batches, as a range deletion of internal keys
    /// deletes notification batches, which can't stay cached.
    pub(in crate::db) fn records_deleted(&self) {
        if let Some(cache) = self.cache.borrow_mut().as_mut() {
            cache.restart(self.shared.last_offset.get() + 1);
        }
    }

    /// Reads into `batches` the next batches of `reader`, from `kv` when the
    /// cache doesn't hold them (see [`super::super::Db::read_next_notifications`]).
    pub(in crate::db) async fn read_next<F: Fs>(
        &self,
        kv: &Kv<F>,
        reader: &mut NotificationsReader,
        batches: &mut NotificationBatches,
    ) -> Result<bool, DbError> {
        batches.clear();
        let start = reader.next;
        // Loaded before the scan: a write gives the tracker its batch once
        // committed, so the scan sees every batch up to it not yet trimmed
        let last_offset = self.shared.last_offset.get();
        let cached = self
            .cache
            .borrow()
            .as_ref()
            .is_some_and(|cache| cache.read(start, batches));
        if !cached {
            scan(kv, start, &mut reader.key, batches).await?;
            // Loaded after the scan, which skips the batches it finds trimmed:
            // the cache holds every batch from where it starts
            let trimmed = self.trimmed_offset.get();
            if trimmed >= start.max(0) && batches.first_offset().is_none_or(|first| first > trimmed)
            {
                return Err(DbError::NotificationsTrimmed { trimmed, start });
            }
        }
        match batches.last_offset() {
            Some(last) => {
                self.read_batch_counter.add(batches.len() as u64);
                self.read_bytes_counter.add(batches.bytes.len() as u64);
                self.read_counter.add(batches.notifications as u64);
                reader.next = last + 1;
                Ok(true)
            }
            None => {
                reader.next = start.max(last_offset + 1);
                Ok(false)
            }
        }
    }
}

impl Drop for Tracker {
    /// Ends the readers, as Go's `Close`: a reader that waits fails, and so
    /// does every wait after it.
    fn drop(&mut self) {
        self.shared.closed.set(true);
        self.shared.wake_readers();
    }
}

/// Reads into `batches` the batches that `kv` stores from offset `start` on,
/// at most [`MAX_READ_BATCHES`], with `key` as the buffer of the key it starts
/// from.
async fn scan<F: Fs>(
    kv: &Kv<F>,
    start: i64,
    key: &mut Vec<u8>,
    batches: &mut NotificationBatches,
) -> Result<(), DbError> {
    notification_key(start, key);
    let opts = IteratorOpts::SHOW_INTERNAL_KEYS;
    let mut it = kv.range_scan(key, LAST_NOTIFICATION_KEY, opts).await?;
    while batches.len() < MAX_READ_BATCHES && it.is_valid() {
        let value = it.value();
        let (offset, notifications) =
            parse_notification_batch(value).map_err(|source| DbError::CorruptedRecord {
                key: it.key().to_vec(),
                source,
            })?;
        batches.push(offset, value.iter().copied(), notifications);
        it.next().await?;
    }
    Ok(())
}

/// A reader of the notification batches, from an offset on, as a subscriber
/// reads them with Go's `ReadNextNotifications`: it waits with
/// [`NotificationsReader::wait`] until the database has committed the batch
/// that it reads next, then reads that batch and the ones after it with
/// [`Db::read_next_notifications`](super::super::Db::read_next_notifications), which
/// moves it past them.
///
/// It waits apart from the database, which a write takes mutably, while a read
/// borrows it. Dropping it removes it from the readers that the commits wake.
#[derive(Debug)]
pub struct NotificationsReader {
    shared: Rc<Shared>,
    /// The task that waits, while it does.
    slot: Rc<RefCell<Option<Waker>>>,
    /// The offset of the next batch to read.
    next: i64,
    /// The key that a read from the store starts from.
    key: Vec<u8>,
}

impl NotificationsReader {
    /// Waits until the database has committed the batch that the reader reads
    /// next.
    ///
    /// Fails if the notifications are disabled, or once the database is
    /// closed.
    pub async fn wait(&mut self) -> Result<(), DbError> {
        if !self.shared.enabled.get() {
            return Err(DbError::NotificationsDisabled);
        }
        poll_fn(|cx| {
            if self.shared.closed.get() {
                return Poll::Ready(Err(DbError::Closed));
            }
            let last_offset = self.shared.last_offset.get();
            if self.next <= last_offset {
                return Poll::Ready(Ok(()));
            }
            tracing::debug!(
                target: LOG_TARGET,
                start_offset = self.next,
                last_notification_offset = last_offset,
                "Waiting for notification to be available"
            );
            let mut slot = self.slot.borrow_mut();
            match &mut *slot {
                Some(waker) => waker.clone_from(cx.waker()),
                None => *slot = Some(cx.waker().clone()),
            }
            Poll::Pending
        })
        .await
    }
}

impl Drop for NotificationsReader {
    fn drop(&mut self) {
        self.shared
            .readers
            .borrow_mut()
            .retain(|slot| !Rc::ptr_eq(slot, &self.slot));
    }
}
