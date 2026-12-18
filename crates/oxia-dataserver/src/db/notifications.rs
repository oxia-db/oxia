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

//! The notifications of the writes, as Go's `notifications_tracker.go` has
//! them: what each write does to the regular keys, which the database writes
//! in the batch of the write, as the notification batch of its log entry, and
//! the tracker of the batches, from which the subscribers read them, and which
//! the trimmer deletes once past their retention.
//!
//! The tracker records Go's metrics of the notifications read.

use std::cell::{Cell, RefCell};
use std::future::poll_fn;
use std::ops::Range;
use std::rc::Rc;
use std::task::{Poll, Waker};

use buffa::encoding::{Tag, WireType, decode_varint, skip_field, varint_len};
use buffa::types::{
    bytes_encoded_len, encode_bytes, encode_fixed64, encode_int32, encode_int64, int32_encoded_len,
    int64_encoded_len, put_len_delimited_header,
};
use buffa::{DecodeError, EncodeSink};
use oxia_common::constant::INTERNAL_KEY_PREFIX;
use oxia_common::metric::{Counter, KeyValue, Unit, new_counter};
use oxia_proto::io::oxia::proto::v1::NotificationType;
use roble::Fs;

use self::cache::Cache;
use super::kvstore::{Comparison, GetBuf, IteratorOpts, Kv, WriteBatch};
use super::{DbError, DeferredSplitFilter, INVALID_OFFSET, push_hex16};
use oxia_proto::proto::StorageEntryView;

mod cache;
mod trimmer;

pub(super) use self::trimmer::NotificationsTrimmer;

/// The start of the keys of the notification batches, whose values are not
/// storage entries.
pub(super) const NOTIFICATIONS_PREFIX: &[u8] = b"__oxia/notifications/";

/// The key of the batch at the largest offset, which sorts after the keys of
/// all the others.
const LAST_NOTIFICATION_KEY: &[u8] = b"__oxia/notifications/7fffffffffffffff";

/// The key of the offset of the last notification batch that the retention
/// deleted.
pub(super) const TRIMMED_NOTIFICATIONS_KEY: &[u8] = b"__oxia/trimmed-notifications";

/// The most batches that a read returns.
pub(super) const MAX_READ_BATCHES: usize = 100;

/// The notifications of a write. The write records what each of its
/// operations does to a key, then writes them, sorted by key, as the
/// notification batch of its log entry. They are kept from one write to the
/// next, with the room of their buffers (D39).
#[derive(Debug, Default)]
pub struct Notifications {
    /// Whether the database's notifications are enabled: when they are not,
    /// it records none, and writes no batch.
    enabled: bool,
    shard: i64,
    offset: i64,
    timestamp: u64,
    /// The notifications, in the order of the operations, until they are
    /// sorted.
    pending: Vec<Pending>,
    /// The keys of the notifications and the ends of their ranges, one after
    /// the other.
    bytes: Vec<u8>,
    /// The key of the batch.
    key: Vec<u8>,
    /// The batch, encoded: the write puts these bytes in its batch, and the
    /// tracker caches them once it commits.
    encoded: Vec<u8>,
    /// The deferred filter of a split child that still holds records outside
    /// its hash range, for the writes of its own terms (see
    /// [`Notifications::deleted_record`]).
    split_filter: Option<DeferredSplitFilter>,
}

/// A notification, whose key and range end are in [`Notifications::bytes`].
#[derive(Debug)]
struct Pending {
    /// Its position among the notifications of the write.
    position: usize,
    kind: NotificationType,
    key: Range<usize>,
    version_id: Option<i64>,
    key_range_last: Option<Range<usize>>,
}

impl Notifications {
    /// Starts the notifications of the write of `shard` at `offset`, which
    /// records them if they are `enabled`.
    pub(super) fn start(&mut self, enabled: bool, shard: i64, offset: i64, timestamp: u64) {
        self.enabled = enabled;
        self.shard = shard;
        self.offset = offset;
        self.timestamp = timestamp;
        self.pending.clear();
        self.bytes.clear();
    }

    /// Records that the write put `key`, which now has `version_id`: it
    /// created the key if the key was never modified.
    pub fn modified(&mut self, key: &[u8], version_id: i64, modifications_count: i64) {
        let kind = if modifications_count > 0 {
            NotificationType::KEY_MODIFIED
        } else {
            NotificationType::KEY_CREATED
        };
        self.add(kind, key, Some(version_id), None);
    }

    /// Records that the write deleted `key`.
    pub fn deleted(&mut self, key: &[u8]) {
        self.add(NotificationType::KEY_DELETED, key, None, None);
    }

    /// Whether the deletion of a record that the write didn't read, such as an
    /// ephemeral record of a session that ends, is notified with
    /// [`Notifications::deleted_record`], rather than
    /// [`Notifications::deleted`], as Go's `NeedsDeletedRecord`.
    pub fn needs_deleted_record(&self) -> bool {
        self.enabled && self.split_filter.is_some()
    }

    /// Records that the write deleted the record at `key`, whose entry is
    /// `entry`, if it found it, as Go's `DeletedRecord`: a split child that
    /// still holds records outside its hash range doesn't notify the deletion
    /// of one it doesn't keep, which doesn't exist for its clients.
    pub fn deleted_record(&mut self, key: &[u8], entry: Option<&StorageEntryView<'_>>) {
        if let (Some(filter), Some(entry)) = (&self.split_filter, entry)
            && !filter.keeps(key, entry)
        {
            return;
        }
        self.deleted(key);
    }

    /// Sets the deferred filter of a split child, for the writes of its own
    /// terms, or none.
    pub(super) fn set_split_filter(&mut self, filter: Option<DeferredSplitFilter>) {
        self.split_filter = filter;
    }

    /// Records that the write deleted the keys from `start` up to `end`. An
    /// empty end is kept as it is: the clients read it as all the keys from
    /// `start` on, which is what the write deletes.
    pub fn deleted_range(&mut self, start: &[u8], end: &[u8]) {
        self.add(NotificationType::KEY_RANGE_DELETED, start, None, Some(end));
    }

    /// Records a notification of `key`, unless it is an internal key, which
    /// the clients don't see. A range is notified by its start: one that
    /// covers both internal and regular keys is rejected before its
    /// notification, once the feature that tells them apart is enabled.
    fn add(
        &mut self,
        kind: NotificationType,
        key: &[u8],
        version_id: Option<i64>,
        key_range_last: Option<&[u8]>,
    ) {
        if !self.enabled || key.starts_with(INTERNAL_KEY_PREFIX) {
            return;
        }
        let key = self.push_bytes(key);
        let key_range_last = key_range_last.map(|end| self.push_bytes(end));
        self.pending.push(Pending {
            position: self.pending.len(),
            kind,
            key,
            version_id,
            key_range_last,
        });
    }

    fn push_bytes(&mut self, bytes: &[u8]) -> Range<usize> {
        let start = self.bytes.len();
        self.bytes.extend_from_slice(bytes);
        start..self.bytes.len()
    }

    /// Writes the notification batch to `batch`, under the key of its offset,
    /// if the notifications are enabled: a write that notifies nothing writes
    /// one too. The batch is encoded into a buffer of its own, which the
    /// tracker caches once the write commits (see [`Tracker::committed`]):
    /// encoded into `batch`, roble would copy it out for the index of the
    /// batch, into a buffer that it allocates.
    pub(super) fn write<F: Fs>(&mut self, batch: &mut WriteBatch<'_, F>) -> Result<(), DbError> {
        if !self.enabled {
            return Ok(());
        }
        self.seal();
        notification_key(self.offset, &mut self.key);
        let mut encoded = std::mem::take(&mut self.encoded);
        encoded.clear();
        encoded.reserve(self.encoded_len());
        self.encode(&mut encoded);
        self.encoded = encoded;
        batch.put(&self.key, &self.encoded)
    }

    /// Sorts the notifications by key, and keeps the last of each key, which
    /// supersedes the ones before it. Every replica must write the same bytes:
    /// they feed the database's checksum. Sorting by key, then by position
    /// with the latest first, keeps the one that a stable sort would, without
    /// the room that a stable sort takes.
    fn seal(&mut self) {
        let bytes = &self.bytes;
        self.pending.sort_unstable_by(|a, b| {
            bytes[a.key.clone()]
                .cmp(&bytes[b.key.clone()])
                .then(b.position.cmp(&a.position))
        });
        self.pending
            .dedup_by(|later, kept| bytes[later.key.clone()] == bytes[kept.key.clone()]);
    }

    /// The length of the batch, encoded as a `NotificationBatch`.
    fn encoded_len(&self) -> usize {
        let mut len = 0;
        if self.shard != 0 {
            len += 1 + int64_encoded_len(self.shard);
        }
        if self.offset != 0 {
            len += 1 + int64_encoded_len(self.offset);
        }
        if self.timestamp != 0 {
            len += 1 + 8;
        }
        for pending in &self.pending {
            let entry = self.entry_len(pending);
            len += 1 + varint_len(entry as u64) + entry;
        }
        len
    }

    /// The length of the `NotificationEntry` of `pending`. Its key is
    /// optional, and its value a message: both are written, even when empty.
    fn entry_len(&self, pending: &Pending) -> usize {
        let value = self.value_len(pending);
        1 + bytes_encoded_len(&self.bytes[pending.key.clone()])
            + 1
            + varint_len(value as u64)
            + value
    }

    /// The length of the `Notification` of `pending`. Its type is left out
    /// when it is the first, and its optional fields when they are not set.
    fn value_len(&self, pending: &Pending) -> usize {
        let mut len = 0;
        let kind = pending.kind as i32;
        if kind != 0 {
            len += 1 + int32_encoded_len(kind);
        }
        if let Some(version_id) = pending.version_id {
            len += 1 + int64_encoded_len(version_id);
        }
        if let Some(end) = &pending.key_range_last {
            len += 1 + bytes_encoded_len(&self.bytes[end.clone()]);
        }
        len
    }

    /// Encodes the batch, in the bytes that Go's `NotificationBatch` encodes
    /// to: the fields in the order of their numbers, the ones of a zero value
    /// left out unless they are optional.
    fn encode(&self, buf: &mut impl EncodeSink) {
        if self.shard != 0 {
            Tag::new(1, WireType::Varint).encode(buf);
            encode_int64(self.shard, buf);
        }
        if self.offset != 0 {
            Tag::new(2, WireType::Varint).encode(buf);
            encode_int64(self.offset, buf);
        }
        if self.timestamp != 0 {
            Tag::new(3, WireType::Fixed64).encode(buf);
            encode_fixed64(self.timestamp, buf);
        }
        for pending in &self.pending {
            put_len_delimited_header(4, self.entry_len(pending) as u64, buf);
            Tag::new(1, WireType::LengthDelimited).encode(buf);
            encode_bytes(&self.bytes[pending.key.clone()], buf);
            put_len_delimited_header(2, self.value_len(pending) as u64, buf);
            let kind = pending.kind as i32;
            if kind != 0 {
                Tag::new(1, WireType::Varint).encode(buf);
                encode_int32(kind, buf);
            }
            if let Some(version_id) = pending.version_id {
                Tag::new(2, WireType::Varint).encode(buf);
                encode_int64(version_id, buf);
            }
            if let Some(end) = &pending.key_range_last {
                Tag::new(3, WireType::LengthDelimited).encode(buf);
                encode_bytes(&self.bytes[end.clone()], buf);
            }
        }
    }
}

/// Writes into `key` the key of the notification batch of the log entry at
/// `offset`, in hexadecimal (see [`push_hex16`]).
pub(super) fn notification_key(offset: i64, key: &mut Vec<u8>) {
    key.clear();
    key.extend_from_slice(NOTIFICATIONS_PREFIX);
    push_hex16(offset, key);
}

/// The offset of the encoded notification batch `data`, and the number of
/// notifications it carries, read without decoding them.
pub(super) fn parse_notification_batch(mut data: &[u8]) -> Result<(i64, usize), DecodeError> {
    let mut offset = 0;
    let mut notifications = 0;
    while !data.is_empty() {
        let tag = Tag::decode(&mut data)?;
        // The offset is the field 2 of a batch, and each notification a field 4
        if tag.field_number() == 2 && tag.wire_type() == WireType::Varint {
            offset = decode_varint(&mut data)? as i64;
            continue;
        }
        skip_field(tag, &mut data)?;
        if tag.field_number() == 4 {
            notifications += 1;
        }
    }
    Ok((offset, notifications))
}

/// The offset of the last notification batch that `kv` stores, or -1 if it
/// stores none.
pub(super) async fn read_last_offset<F: Fs>(kv: &Kv<F>, buf: &mut GetBuf) -> Result<i64, DbError> {
    let opts = IteratorOpts::SHOW_INTERNAL_KEYS;
    if !kv
        .get(LAST_NOTIFICATION_KEY, Comparison::Floor, opts, buf)
        .await?
    {
        return Ok(INVALID_OFFSET);
    }
    let Some(digits) = buf.key().strip_prefix(NOTIFICATIONS_PREFIX) else {
        return Ok(INVALID_OFFSET);
    };
    offset_of(digits).ok_or_else(|| DbError::InvalidNotificationKey {
        key: buf.key().to_vec(),
    })
}

/// The offset in `digits`, the end of the key of a batch, as
/// [`notification_key`] writes it: a hex number, of any length, with a sign
/// or not. Go reads it with `Sscanf`, which also takes the spaces before it,
/// and stops at the first character that is not a hex digit, or after 16:
/// they differ only on keys that the database doesn't write, such as `0z`,
/// which Go reads as 0.
fn offset_of(digits: &[u8]) -> Option<i64> {
    i64::from_str_radix(std::str::from_utf8(digits).ok()?, 16).ok()
}

/// Notification batches, encoded, as they are stored, in the order of their
/// offsets, as a read returns them. They are kept from one read to the next,
/// with the room of their buffers (D39).
#[derive(Debug, Default)]
pub struct NotificationBatches {
    /// The bytes of the batches, one after the other.
    bytes: Vec<u8>,
    /// The offset of each batch, and where its bytes end.
    batches: Vec<(i64, usize)>,
    /// The number of notifications that the batches carry.
    notifications: usize,
}

impl NotificationBatches {
    /// The number of batches.
    pub fn len(&self) -> usize {
        self.batches.len()
    }

    /// Whether there is no batch.
    pub fn is_empty(&self) -> bool {
        self.batches.is_empty()
    }

    /// The offset and the bytes of each batch.
    pub fn iter(&self) -> impl Iterator<Item = (i64, &[u8])> {
        let mut start = 0;
        self.batches.iter().map(move |&(offset, end)| {
            let bytes = &self.bytes[start..end];
            start = end;
            (offset, bytes)
        })
    }

    /// The number of notifications that the batches carry.
    pub fn notifications(&self) -> usize {
        self.notifications
    }

    /// Adds the batch at `offset`, of `bytes`, which carries `notifications`
    /// notifications.
    pub(super) fn push(
        &mut self,
        offset: i64,
        bytes: impl IntoIterator<Item = u8>,
        notifications: usize,
    ) {
        self.bytes.extend(bytes);
        self.batches.push((offset, self.bytes.len()));
        self.notifications += notifications;
    }

    /// Adds the batch at `offset`, encoded in `bytes`, counting its
    /// notifications.
    pub(super) fn push_encoded(&mut self, offset: i64, bytes: &[u8]) -> Result<(), DbError> {
        let (_, notifications) =
            parse_notification_batch(bytes).map_err(DbError::CorruptedNotificationBatch)?;
        self.push(offset, bytes.iter().copied(), notifications);
        Ok(())
    }

    fn clear(&mut self) {
        self.bytes.clear();
        self.batches.clear();
        self.notifications = 0;
    }

    fn first_offset(&self) -> Option<i64> {
        self.batches.first().map(|&(offset, _)| offset)
    }

    fn last_offset(&self) -> Option<i64> {
        self.batches.last().map(|&(offset, _)| offset)
    }
}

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
pub(super) struct Tracker {
    shared: Rc<Shared>,
    /// The offset of the last batch that the retention deleted, or -1: a
    /// reader past it misses none.
    trimmed_offset: Cell<i64>,
    /// The cache, from the first reader on: until then, which is forever on a
    /// follower, the commits copy no batch.
    cache: RefCell<Option<Cache>>,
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
    pub(super) fn new(last_offset: i64, trimmed_offset: i64, labels: &[KeyValue]) -> Self {
        Tracker {
            read_counter: new_counter(
                "oxia_server_notifications_read",
                "The total number of notifications",
                Unit("count"),
                labels,
            ),
            read_batch_counter: new_counter(
                "oxia_server_notifications_read_batches",
                "The total number of notification batches",
                Unit("count"),
                labels,
            ),
            // Go names it as the count of the notifications, which its unit
            // tells apart. nanometer keeps one metric per name: under this
            // one, the exporter gives it the same name, as it doesn't add the
            // unit twice, `oxia_server_notifications_read_bytes_total`
            read_bytes_counter: new_counter(
                "oxia_server_notifications_read_bytes",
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
    pub(super) fn enabled(&self) -> bool {
        self.shared.enabled.get()
    }

    /// Enables or disables the notifications. A reader that waits keeps
    /// waiting.
    pub(super) fn set_enabled(&self, enabled: bool) {
        self.shared.enabled.set(enabled);
    }

    /// The offset of the last batch that the retention deleted, or -1.
    pub(super) fn trimmed_offset(&self) -> i64 {
        self.trimmed_offset.get()
    }

    /// A reader of the batches from offset `start` on. The first one creates
    /// the cache, as Go's first read does: from then on, the writes cache
    /// their batches.
    pub(super) fn reader(&self, start: i64) -> NotificationsReader {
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
    pub(super) fn committed(&self, notifications: &Notifications) {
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
    pub(super) fn trimmed(&self, offset: i64) {
        self.trimmed_offset.set(offset);
        if let Some(cache) = self.cache.borrow_mut().as_mut() {
            cache.drop_up_to(offset);
        }
    }

    /// Drops the cached batches, as a range deletion of internal keys
    /// deletes notification batches, which can't stay cached.
    pub(super) fn records_deleted(&self) {
        if let Some(cache) = self.cache.borrow_mut().as_mut() {
            cache.restart(self.shared.last_offset.get() + 1);
        }
    }

    /// Reads into `batches` the next batches of `reader`, from `kv` when the
    /// cache doesn't hold them (see [`super::Db::read_next_notifications`]).
    pub(super) async fn read_next<F: Fs>(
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
/// [`Db::read_next_notifications`](super::Db::read_next_notifications), which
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

#[cfg(test)]
mod tests;
