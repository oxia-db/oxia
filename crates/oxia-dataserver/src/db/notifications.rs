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

//! The notifications of a write, as `Notifications` is in Go's
//! `notifications_tracker.go`: what the write does to the regular keys, which
//! the database writes in the batch of the write, as the notification batch of
//! its log entry.
//!
//! Not ported yet: the tracker, which reads the batches for the clients, its
//! cache and its trimmer.

use std::io::Write as _;
use std::ops::Range;

use buffa::EncodeSink;
use buffa::encoding::{Tag, WireType, varint_len};
use buffa::types::{
    bytes_encoded_len, encode_bytes, encode_fixed64, encode_int32, encode_int64, int32_encoded_len,
    int64_encoded_len, put_len_delimited_header,
};
use oxia_common::constant::INTERNAL_KEY_PREFIX;
use oxia_proto::io::oxia::proto::v1::NotificationType;
use roble::Fs;

use super::kvstore::{self, WriteBatch};

/// The start of the keys of the notification batches, whose values are not
/// storage entries.
pub(super) const NOTIFICATIONS_PREFIX: &[u8] = b"__oxia/notifications/";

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
    /// one too.
    pub(super) fn write<F: Fs>(
        &mut self,
        batch: &mut WriteBatch<'_, F>,
    ) -> Result<(), kvstore::Error> {
        if !self.enabled {
            return Ok(());
        }
        self.seal();
        notification_key(self.offset, &mut self.key);
        batch.put_with(&self.key, self.encoded_len(), |mut buf| {
            self.encode(&mut buf);
        })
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
/// `offset`, as Go's `%016x` formats it: 16 hexadecimal digits, or, for a
/// negative offset, a sign and the digits of its magnitude.
pub(super) fn notification_key(offset: i64, key: &mut Vec<u8>) {
    key.clear();
    key.extend_from_slice(NOTIFICATIONS_PREFIX);
    let written = if offset < 0 {
        write!(key, "-{:015x}", offset.unsigned_abs())
    } else {
        write!(key, "{offset:016x}")
    };
    written.expect("a Vec takes every write");
}

#[cfg(test)]
mod tests;
