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

//! The reads of the clients from a shard that leads.

use std::mem;
use std::rc::Rc;

use buffa::Message;
use oxia_async::CancellationToken;
use oxia_db::{
    DatabaseReader, DbError, DbReader, Gets, INVALID_OFFSET, Keys, NotificationBatches,
    NotificationsReader, Records, SequenceUpdates,
};
use oxia_proto::io::oxia::proto::v1::{
    ListRequestView, NotificationBatch, RangeScanRequestView, ReadRequestView,
};
use oxia_proto::replication::Feature;
use roble::Fs;

use super::Serving;
use crate::error::ShardError;

/// The database of a shard that leads, for the reads of a client. A change of the shard
/// doesn't wait for them, but the close of the database does.
#[derive(Debug)]
pub struct Reader<F: Fs> {
    shard: i64,
    db: DbReader<F>,
    /// The context of the streams that the clients opened when this one came.
    streams: Rc<CancellationToken>,
    /// Whether the term has notifications.
    notifications_enabled: bool,
    /// The commit offset of the shard when the client came.
    commit_offset: i64,
}

impl<F: Fs + 'static> Reader<F> {
    /// Reads the database of the leader that serves with `serving`.
    pub(crate) fn new<R: 'static>(serving: &Serving<F, R>) -> Self {
        let env = serving.quorum.env();
        Reader {
            shard: env.shard,
            db: serving.db.clone(),
            streams: env.streams(),
            notifications_enabled: serving.term.config.notifications_enabled,
            commit_offset: serving.offsets.commit_offset(),
        }
    }
}

impl<F: Fs> Reader<F> {
    /// Whether the database enabled `feature`.
    #[must_use]
    pub fn has_feature(&self, feature: Feature) -> bool {
        self.db.features().contains(feature)
    }

    /// The records of the gets of `request`, as Go's `Read`.
    #[must_use]
    pub fn read<'request>(
        &self,
        request: &'request ReadRequestView<'request>,
    ) -> Gets<'request, F> {
        tracing::debug!(shard = self.shard, "Received read request");
        self.db.read(request)
    }

    /// The keys in the range of `request`, as Go's `List`, through the index that it names,
    /// if any.
    ///
    /// # Errors
    ///
    /// Those of the database.
    pub async fn list(&self, request: &ListRequestView<'_>) -> Result<Keys<F>, ShardError> {
        tracing::debug!(
            shard = self.shard,
            start_inclusive = %request.start_inclusive.escape_ascii(),
            end_exclusive = %request.end_exclusive.escape_ascii(),
            "Received list request"
        );
        Ok(self.db.list(request).await?)
    }

    /// The records in the range of `request`, as Go's `RangeScan`, through the index that it
    /// names, if any.
    ///
    /// # Errors
    ///
    /// Those of the database.
    pub async fn range_scan(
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

    /// The last key of the sequence `key`, as Go's `GetSequenceUpdates`: first the one that
    /// the database holds, if any, then the key of every write that commits one, of those
    /// that came meanwhile only the last.
    ///
    /// # Errors
    ///
    /// Those of the read of the last key.
    pub async fn sequence_updates(&self, key: &[u8]) -> Result<SequenceUpdates, ShardError> {
        tracing::debug!(
            shard = self.shard,
            key = %key.escape_ascii(),
            "Received get sequence updates request"
        );
        Ok(self.db.sequence_updates(key).await?)
    }

    /// The notifications of the shard after the offset `after`, or after the batches that
    /// the retention deleted after it, or after the commit offset without one, as Go's
    /// `GetNotifications`. They go on across the terms that this member leads.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotificationsNotEnabled`]: the term has no notifications.
    pub fn subscribe(&self, after: Option<i64>) -> Result<Subscription<F>, ShardError> {
        if !self.notifications_enabled {
            return Err(ShardError::NotificationsNotEnabled);
        }
        let offset = match after {
            Some(offset) => match self.db.trimmed_notifications_offset() {
                INVALID_OFFSET => offset,
                trimmed => offset.max(trimmed),
            },
            None => self.commit_offset,
        };
        let shard = self.shard;
        tracing::debug!(shard, offset, "Sending first dummy notification");
        let confirmation = NotificationBatch {
            shard,
            offset,
            ..NotificationBatch::default()
        };
        let mut first = NotificationBatches::default();
        first.push(offset, confirmation.encode_to_vec(), 0);
        Ok(Subscription {
            shard,
            first,
            confirmed: false,
            reader: self.db.notifications(offset),
        })
    }

    /// Runs `stream`, of a client, until it ends, or the shard follows another leader, or
    /// closes, as Go's calls that monitor the context of the leader.
    ///
    /// The reader goes first. Nothing runs the stream of a client that stops reading it, not even to
    /// end it: the shard would wait for it to close its database.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`]: the shard ended the stream.
    pub async fn until_ended<T>(self, stream: impl Future<Output = T>) -> Result<T, ShardError> {
        let Reader { db, streams, .. } = self;
        drop(db);
        let ended = streams.run_until_cancelled(stream).await;
        ended.ok_or(ShardError::Closed)
    }
}

/// A subscription to the notifications of a shard.
#[derive(Debug)]
pub struct Subscription<F: Fs> {
    shard: i64,
    /// The first batch, which is empty: it tells the client where the subscription starts.
    first: NotificationBatches,
    /// Whether `next` gave it.
    confirmed: bool,
    reader: NotificationsReader<F>,
}

impl<F: Fs> Subscription<F> {
    /// The next batches, encoded, each with its offset, once the writes commit some. The
    /// first one is empty, at the offset that the subscription starts after.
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
