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

use super::notifications::parse_notification_batch;
use crate::db::DbError;

/// Notification batches, encoded, as they are stored, in the order of their
/// offsets, as a read returns them. They are kept from one read to the next,
/// with the room of their buffers (D39).
#[derive(Debug, Default)]
pub struct NotificationBatches {
    /// The bytes of the batches, one after the other.
    pub(super) bytes: Vec<u8>,
    /// The offset of each batch, and where its bytes end.
    batches: Vec<(i64, usize)>,
    /// The number of notifications that the batches carry.
    pub(super) notifications: usize,
}

impl NotificationBatches {
    /// The number of batches.
    #[must_use]
    pub fn len(&self) -> usize {
        self.batches.len()
    }

    /// Whether there is no batch.
    #[must_use]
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
    #[must_use]
    pub fn notifications(&self) -> usize {
        self.notifications
    }

    /// Adds the batch at `offset`, of `bytes`, which carries `notifications`
    /// notifications.
    pub(in crate::db) fn push(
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
    pub(in crate::db) fn push_encoded(&mut self, offset: i64, bytes: &[u8]) -> Result<(), DbError> {
        let (_, notifications) =
            parse_notification_batch(bytes).map_err(DbError::CorruptedNotificationBatch)?;
        self.push(offset, bytes.iter().copied(), notifications);
        Ok(())
    }

    pub(super) fn clear(&mut self) {
        self.bytes.clear();
        self.batches.clear();
        self.notifications = 0;
    }

    pub(super) fn first_offset(&self) -> Option<i64> {
        self.batches.first().map(|&(offset, _)| offset)
    }

    pub(super) fn last_offset(&self) -> Option<i64> {
        self.batches.last().map(|&(offset, _)| offset)
    }
}
