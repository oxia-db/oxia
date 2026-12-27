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

//! The reads of a subscriber to the notifications.

use roble::{FileFs, Fs};

use super::{Cursor, NotificationBatches};
use crate::{DbError, WeakDbReader};

/// The notifications of a database, from an offset on, as a subscriber reads them with Go's
/// `ReadNextNotifications`.
///
/// It keeps the database open through a read only: the database closes without waiting for a reader
/// that waits, which it ends.
#[derive(Debug)]
pub struct NotificationsReader<F: Fs = FileFs> {
    db: WeakDbReader<F>,
    cursor: Cursor,
    pub(crate) batches: NotificationBatches,
}

impl<F: Fs> NotificationsReader<F> {
    pub(crate) fn new(db: WeakDbReader<F>, cursor: Cursor) -> Self {
        NotificationsReader {
            db,
            cursor,
            batches: NotificationBatches::default(),
        }
    }

    /// The next batches, at most 100, one at least. It waits until the database commits one, as it
    /// does again if the retention deleted those that it waited for.
    ///
    /// # Errors
    ///
    /// - [`DbError::NotificationsDisabled`]: the term has no notifications.
    /// - [`DbError::NotificationsTrimmed`]: the retention deleted batches that it would skip.
    /// - [`DbError::Closed`]: the database is closed.
    /// - Those of the store, and a batch that is damaged.
    pub async fn next(&mut self) -> Result<&NotificationBatches, DbError> {
        loop {
            self.wait().await?;
            if self.read().await? {
                return Ok(&self.batches);
            }
        }
    }

    /// The batches that [`next`](Self::next) gave last.
    #[must_use]
    pub fn batches(&self) -> &NotificationBatches {
        &self.batches
    }

    /// Waits until the database has committed the batch that it reads next.
    pub(crate) async fn wait(&mut self) -> Result<(), DbError> {
        self.cursor.wait().await
    }

    /// Reads the next batches, and returns whether there is one.
    pub(crate) async fn read(&mut self) -> Result<bool, DbError> {
        let db = self.db.upgrade().ok_or(DbError::Closed)?;
        let (cursor, batches) = (&mut self.cursor, &mut self.batches);
        db.inner.read_next_notifications(cursor, batches).await
    }
}

#[cfg(test)]
#[path = "../test/notifications/reader.rs"]
mod tests;
