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
use oxia_async::CancellationToken;
use oxia_db::{
    DatabaseReader, DbReader, Gets, INVALID_OFFSET, Keys, NotificationsReader, Records, Stats,
};
use oxia_proto::io::oxia::proto::v1::{
    ListRequestView, NotificationBatch, RangeScanRequestView, ReadRequestView,
};
use roble::Fs;

use crate::ShardReader;
use crate::error::ShardError;
use crate::storage::log::LogReader;
use crate::storage::replica::Replica;

/// The local replica of a leader, for those who read it: the clients, through their shard, and
/// the status of the shard. It keeps the database open, as each read of it does.
#[derive(Debug)]
pub(crate) struct ReplicaReader<F: Fs> {
    shard: i64,
    db: DbReader<F>,
    log: LogReader,
    /// Whether the term has notifications.
    notifications_enabled: bool,
    /// The context of the streams of the clients, which outlasts the term.
    streams: Rc<CancellationToken>,
}

impl<F: Fs> ReplicaReader<F> {
    /// Reads `replica`, in its term.
    pub(super) fn new<R>(replica: &Replica<F, R>) -> Self {
        ReplicaReader {
            shard: replica.env().shard,
            db: replica.reader().clone(),
            log: replica.log().clone(),
            notifications_enabled: replica.term().config.notifications_enabled,
            streams: replica.env().streams(),
        }
    }

    /// The context of the streams of the clients.
    pub(crate) fn streams(&self) -> &Rc<CancellationToken> {
        &self.streams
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
        Ok(SequenceUpdates {
            streams: Rc::clone(&self.streams),
            updates: self.db.sequence_updates(key).await?,
        })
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
            None => self.log.quorum_commit_offset(),
        };
        let shard = self.shard;
        tracing::debug!(shard, offset, "Sending first dummy notification");
        Ok(Notifications {
            shard,
            streams: Rc::clone(&self.streams),
            first: (offset, confirmation(shard, offset)),
            is_confirmed: false,
            reader: self.db.notifications(offset),
            given: 0,
        })
    }
}

/// The batch that tells a client that it gets the notifications of `shard` after `offset`: an
/// empty one.
fn confirmation(shard: i64, offset: i64) -> Vec<u8> {
    let batch = NotificationBatch {
        shard,
        offset,
        ..NotificationBatch::default()
    };
    batch.encode_to_vec()
}

/// The last keys of a sequence, as a client gets them. They end as the shard follows another leader,
/// or closes. They hold nothing of it while they wait for the next write.
#[derive(Debug)]
pub struct SequenceUpdates {
    streams: Rc<CancellationToken>,
    updates: oxia_db::SequenceUpdates,
}

impl SequenceUpdates {
    /// The last key of the sequence, once a write commits another, or none once they have ended.
    pub async fn next(&mut self) -> Option<&[u8]> {
        // Even if a write committed one
        if self.streams.is_cancelled() {
            return None;
        }
        let next = self.streams.run_until_cancelled(self.updates.next());
        next.await.flatten()
    }
}

/// The notifications of a shard, as a client gets them. They end as the shard follows another
/// leader, or closes. They keep the database open through a read only, not while they wait for the
/// next write.
#[derive(Debug)]
pub struct Notifications<F: Fs> {
    shard: i64,
    streams: Rc<CancellationToken>,
    /// The batch that `next` gives first, with its offset.
    first: (i64, Vec<u8>),
    /// Whether it gave it.
    is_confirmed: bool,
    reader: NotificationsReader<F>,
    /// How many `next` gave of the batches that the reader read last.
    given: usize,
}

impl<F: Fs> Notifications<F> {
    /// The next batch, encoded, with its offset, once the writes commit one. The first one is empty,
    /// at the offset that they start after.
    ///
    /// # Errors
    ///
    /// - [`ShardError::Closed`]: they have ended.
    /// - Those of the database, as when a term disables the notifications.
    pub async fn next(&mut self) -> Result<(i64, &[u8]), ShardError> {
        // Even if there are more to give
        if self.streams.is_cancelled() {
            return Err(ShardError::Closed);
        }
        if !mem::replace(&mut self.is_confirmed, true) {
            let (offset, batch) = &self.first;
            return Ok((*offset, batch));
        }
        if self.given == self.reader.batches().len() {
            let next = self.streams.run_until_cancelled(self.reader.next());
            let batches = next.await.ok_or(ShardError::Closed)??;
            tracing::debug!(
                shard = self.shard,
                list_size = batches.len(),
                "Got a new list of notification batches"
            );
            self.given = 0;
        }
        let batch = self.reader.batches().get(self.given);
        self.given += 1;
        Ok(batch.expect("the reader gives one at least"))
    }
}
