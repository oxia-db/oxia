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

//! The reads of the clients from the replica of a leader.

use std::mem;
use std::rc::Rc;

use buffa::Message;
use oxia_db::{
    DatabaseReader, DbError, DbReader, EndOnClose, Gets, INVALID_OFFSET, Keys, NotificationBatches,
    NotificationsReader, ReadInProgress, Records, SequenceUpdates, Stats,
};
use oxia_proto::io::oxia::proto::v1::{
    ListRequestView, NotificationBatch, RangeScanRequestView, ReadRequestView,
};
use roble::Fs;

use crate::ShardReader;
use crate::error::ShardError;
use crate::log::Offsets;
use crate::replica::Replica;

/// The local replica of a leader, for those who read it: the clients, through their shard, and
/// the status of the shard. It keeps the database open, as each read of it does.
#[derive(Debug)]
pub(crate) struct ReplicaReader<F: Fs> {
    shard: i64,
    db: DbReader<F>,
    offsets: Offsets,
    /// Whether the term has notifications.
    notifications_enabled: bool,
}

impl<F: Fs> ReplicaReader<F> {
    /// Reads `replica`, in its term.
    pub(super) fn new<R>(replica: &Replica<F, R>) -> Self {
        ReplicaReader {
            shard: replica.env().shard,
            db: replica.reader().clone(),
            offsets: replica.log().offsets().clone(),
            notifications_enabled: replica.term().config.notifications_enabled,
        }
    }

    /// The statistics of the database.
    pub(crate) async fn stats(&self) -> Stats {
        self.db.stats().await
    }
}

impl<F: Fs + 'static> ShardReader for ReplicaReader<F> {
    type Fs = F;

    async fn read<'request>(
        &self,
        request: &'request ReadRequestView<'request>,
    ) -> Result<Gets<'request, F>, ShardError> {
        tracing::debug!(shard = self.shard, "Received read request");
        Ok(self.db.read(request))
    }

    async fn list(&self, request: &ListRequestView<'_>) -> Result<Keys<F>, ShardError> {
        tracing::debug!(
            shard = self.shard,
            start_inclusive = %request.start_inclusive.escape_ascii(),
            end_exclusive = %request.end_exclusive.escape_ascii(),
            "Received list request"
        );
        Ok(self.db.list(request).await?)
    }

    async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
    ) -> Result<Records<F>, ShardError> {
        tracing::debug!(
            shard = self.shard,
            start_inclusive = %request.start_inclusive.escape_ascii(),
            end_exclusive = %request.end_exclusive.escape_ascii(),
            "Received range-scan request"
        );
        Ok(self.db.range_scan(request).await?)
    }

    async fn sequence_updates(&self, key: &[u8]) -> Result<SequenceUpdates, ShardError> {
        tracing::debug!(
            shard = self.shard,
            key = %key.escape_ascii(),
            "Received get sequence updates request"
        );
        Ok(self.db.sequence_updates(key).await?)
    }

    async fn notifications(&self, after: Option<i64>) -> Result<Notifications<F>, ShardError> {
        if !self.notifications_enabled {
            return Err(ShardError::NotificationsNotEnabled);
        }
        let offset = match after {
            Some(offset) => match self.db.trimmed_notifications_offset() {
                INVALID_OFFSET => offset,
                trimmed => offset.max(trimmed),
            },
            None => self.offsets.commit_offset(),
        };
        let shard = self.shard;
        tracing::debug!(shard, offset, "Sending first dummy notification");
        Ok(Notifications {
            shard,
            first: confirmation(shard, offset),
            confirmed: false,
            reader: self.db.notifications(offset),
        })
    }

    fn end_on_close(&self, read: Rc<dyn ReadInProgress>) -> Result<EndOnClose, ShardError> {
        Ok(self.db.end_on_close(read))
    }
}

/// The batch that tells a client that it gets the notifications of `shard` after `offset`: an
/// empty one.
fn confirmation(shard: i64, offset: i64) -> NotificationBatches {
    let batch = NotificationBatch {
        shard,
        offset,
        ..NotificationBatch::default()
    };
    let mut batches = NotificationBatches::default();
    batches.push(offset, batch.encode_to_vec(), 0);
    batches
}

/// The notifications of a shard, as a client gets them. They keep the database open through a
/// read only, not while they wait for the next write.
#[derive(Debug)]
pub struct Notifications<F: Fs> {
    shard: i64,
    /// The batch that `next` gives first.
    first: NotificationBatches,
    /// Whether it gave it.
    confirmed: bool,
    reader: NotificationsReader<F>,
}

impl<F: Fs> Notifications<F> {
    /// The next batches, encoded, each with its offset, once the writes commit some. The
    /// first one is empty, at the offset that they start after.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: the shard closed the database.
    /// - Those of the database, as when a term disables the notifications.
    pub async fn next(&mut self) -> Result<&NotificationBatches, ShardError> {
        if !mem::replace(&mut self.confirmed, true) {
            return Ok(&self.first);
        }
        let batches = self.reader.next().await.map_err(|error| match error {
            DbError::Closed => ShardError::Closed,
            error => error.into(),
        })?;
        tracing::debug!(
            shard = self.shard,
            list_size = batches.len(),
            "Got a new list of notification batches"
        );
        Ok(batches)
    }
}
