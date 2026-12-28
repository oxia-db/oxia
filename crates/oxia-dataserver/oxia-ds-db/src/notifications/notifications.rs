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

//! The notifications of a write, which it stores as the batch of its log entry, and their keys.

use std::ops::Range;

use buffa::encoding::{Tag, WireType, decode_varint, skip_field, varint_len};
use buffa::types::{
    bytes_encoded_len, encode_bytes, encode_fixed64, encode_int32, encode_int64, int32_encoded_len,
    int64_encoded_len, put_len_delimited_header,
};
use buffa::{DecodeError, DecodeOptions, EncodeSink};
use oxia_ds_key::INTERNAL_KEY_PREFIX;
use oxia_proto::io::oxia::proto::v1::{NotificationBatch, NotificationType};
use oxia_proto::proto::StorageEntryView;
use roble::Fs;

use crate::db::push_hex16;
use crate::kvstore::{Comparison, GetBuf, IteratorConfig, Kv, WriteBatch};
use crate::split::deferred_filter::DeferredSplitFilter;
use crate::{DbError, INVALID_OFFSET};

/// The start of the keys of the notification batches, whose values are not
/// storage entries.
pub(crate) const NOTIFICATIONS_PREFIX: &[u8] = b"__oxia/notifications/";

/// The key of the batch at the largest offset, which sorts after the keys of
/// all the others.
pub(super) const LAST_NOTIFICATION_KEY: &[u8] = b"__oxia/notifications/7fffffffffffffff";

/// The key of the offset of the last notification batch that the retention
/// deleted.
pub(crate) const TRIMMED_NOTIFICATIONS_KEY: &[u8] = b"__oxia/trimmed-notifications";

/// The most batches that a read returns.
pub(crate) const MAX_READ_BATCHES: usize = 100;

/// The notifications of a write. The write records what each of its
/// operations does to a key, then writes them, sorted by key, as the
/// notification batch of its log entry. They are kept from one write to the
/// next, with the room of their buffers (D39).
#[derive(Debug, Default)]
pub(crate) struct Notifications {
    /// Whether the database's notifications are enabled: when they are not,
    /// it records none, and writes no batch.
    pub(super) enabled: bool,
    pub(super) shard: i64,
    pub(super) offset: i64,
    pub(super) timestamp: u64,
    /// The notifications, in the order of the operations, until they are
    /// sorted.
    pub(super) pending: Vec<Pending>,
    /// The keys of the notifications and the ends of their ranges, one after
    /// the other.
    pub(super) bytes: Vec<u8>,
    /// The key of the batch.
    key: Vec<u8>,
    /// The batch, encoded: the write puts these bytes in its batch, and the
    /// tracker caches them once it commits.
    pub(super) encoded: Vec<u8>,
    /// The deferred filter of a split child that still holds records outside
    /// its hash range, for the writes of its own terms (see
    /// [`Notifications::deleted_record`]).
    split_filter: Option<DeferredSplitFilter>,
}

/// A notification, whose key and range end are in [`Notifications::bytes`].
#[derive(Debug)]
pub(super) struct Pending {
    /// Its position among the notifications of the write.
    position: usize,
    pub(super) kind: NotificationType,
    pub(super) key: Range<usize>,
    pub(super) version_id: Option<i64>,
    pub(super) key_range_last: Option<Range<usize>>,
}

impl Notifications {
    /// Starts the notifications of the write of `shard` at `offset`, which
    /// records them if they are `enabled`.
    pub(crate) fn start(&mut self, enabled: bool, shard: i64, offset: i64, timestamp: u64) {
        self.enabled = enabled;
        self.shard = shard;
        self.offset = offset;
        self.timestamp = timestamp;
        self.pending.clear();
        self.bytes.clear();
    }

    /// Records that the write put `key`, which now has `version_id`: it
    /// created the key if the key was never modified.
    pub(crate) fn modified(&mut self, key: &[u8], version_id: i64, modifications_count: i64) {
        let kind = if modifications_count > 0 {
            NotificationType::KEY_MODIFIED
        } else {
            NotificationType::KEY_CREATED
        };
        self.add(kind, key, Some(version_id), None);
    }

    /// Records that the write deleted `key`.
    pub(crate) fn deleted(&mut self, key: &[u8]) {
        self.add(NotificationType::KEY_DELETED, key, None, None);
    }

    /// Whether the deletion of a record that the write didn't read, such as an
    /// ephemeral record of a session that ends, is notified with
    /// [`Notifications::deleted_record`], rather than
    /// [`Notifications::deleted`], as Go's `NeedsDeletedRecord`.
    pub(crate) fn needs_deleted_record(&self) -> bool {
        self.enabled && self.split_filter.is_some()
    }

    /// Records that the write deleted the record at `key`, whose entry is
    /// `entry`, if it found it, as Go's `DeletedRecord`: a split child that
    /// still holds records outside its hash range doesn't notify the deletion
    /// of one it doesn't keep, which doesn't exist for its clients.
    pub(crate) fn deleted_record(&mut self, key: &[u8], entry: Option<&StorageEntryView<'_>>) {
        if let (Some(filter), Some(entry)) = (&self.split_filter, entry)
            && !filter.keeps(key, entry)
        {
            return;
        }
        self.deleted(key);
    }

    pub(crate) fn set_split_filter(&mut self, filter: Option<DeferredSplitFilter>) {
        self.split_filter = filter;
    }

    /// Records that the write deleted the keys from `start` up to `end`. An
    /// empty end is kept as it is: the clients read it as all the keys from
    /// `start` on, which is what the write deletes.
    pub(crate) fn deleted_range(&mut self, start: &[u8], end: &[u8]) {
        self.add(NotificationType::KEY_RANGE_DELETED, start, None, Some(end));
    }

    /// Records a notification of `key`, unless it is an internal key, which
    /// the clients don't see. A range is notified by its start: one that
    /// covers both internal and regular keys is rejected before its
    /// notification, once the feature that tells them apart is enabled.
    pub(super) fn add(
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
    /// tracker caches once the write commits (see [`Tracker::committed`](super::Tracker::committed)):
    /// encoded into `batch`, roble would copy it out for the index of the
    /// batch, into a buffer that it allocates.
    pub(crate) fn write<F: Fs>(&mut self, batch: &mut WriteBatch<'_, F>) -> Result<(), DbError> {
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
    pub(super) fn seal(&mut self) {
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
    pub(super) fn encoded_len(&self) -> usize {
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
    pub(super) fn encode(&self, buf: &mut impl EncodeSink) {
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
pub(crate) fn notification_key(offset: i64, key: &mut Vec<u8>) {
    key.clear();
    key.extend_from_slice(NOTIFICATIONS_PREFIX);
    push_hex16(offset, key);
}

/// The offset of the encoded notification batch `data`, and the number of
/// notifications it carries, read without decoding them.
pub(crate) fn parse_notification_batch(mut data: &[u8]) -> Result<(i64, usize), DecodeError> {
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

/// The encoded notification batch `data`, decoded as Go's `UnmarshalVT` does:
/// with no limit on the notifications that it carries, or on the fields that
/// this version doesn't know, where buffa sets them by default.
pub(crate) fn decode_notification_batch(data: &[u8]) -> Result<NotificationBatch, DecodeError> {
    DecodeOptions::new()
        .with_element_memory_limit(usize::MAX)
        .with_unknown_field_limit(usize::MAX)
        .decode_from_slice(data)
}

/// The offset of the last notification batch that `kv` stores, or -1 if it
/// stores none.
pub(crate) async fn read_last_offset<F: Fs>(kv: &Kv<F>, buf: &mut GetBuf) -> Result<i64, DbError> {
    let config = IteratorConfig::SHOW_INTERNAL_KEYS;
    if !kv
        .get(LAST_NOTIFICATION_KEY, Comparison::Floor, config, buf)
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
pub(super) fn offset_of(digits: &[u8]) -> Option<i64> {
    i64::from_str_radix(std::str::from_utf8(digits).ok()?, 16).ok()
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
#[path = "../test/notifications/notifications.rs"]
pub mod tests;
