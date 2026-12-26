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

use std::marker::PhantomData;
use std::mem;
use std::slice;

use buffa::Message;
use oxia_db::kvstore::GetBuf;
use oxia_db::{
    INVALID_OFFSET, ListIter, NotificationBatches, NotificationsReader, RangeScanIter,
    SequenceWaiter,
};
use oxia_proto::io::oxia::proto::v1::{
    GetRequestView, GetResponse, ListRequestView, NotificationBatch, RangeScanRequestView,
    ReadRequestView,
};
use oxia_proto::replication::Feature;
use roble::Fs;

use super::secondary_indexes::{
    IndexGetBuf, IndexListIter, IndexRangeScanIter, secondary_index_get, secondary_index_list,
    secondary_index_range_scan,
};
use crate::error::ShardError;
use crate::replica::Storage;
use crate::sm::StateMachine;

/// The database of a shard that leads, for the reads of a client. A change of the shard
/// doesn't wait for them, but the close of the database does.
#[derive(Debug)]
pub struct Reader<F: Fs> {
    shard: i64,
    sm: StateMachine<F>,
    /// Whether the term has notifications.
    notifications_enabled: bool,
    /// The commit offset of the shard when the client came.
    commit_offset: i64,
}

impl<F: Fs + 'static> Reader<F> {
    pub(crate) fn new<R>(storage: &Storage<F, R>) -> Self {
        Reader {
            shard: storage.env.shard,
            sm: storage.sm.clone(),
            notifications_enabled: storage.options.notifications_enabled,
            commit_offset: storage.offsets.commit_offset(),
        }
    }

    /// Whether the database enabled `feature`.
    #[must_use]
    pub fn has_feature(&self, feature: Feature) -> bool {
        self.sm.features().contains(feature)
    }

    /// The records of the gets of `request`, as Go's `Read`.
    #[must_use]
    pub fn read<'a>(&'a self, request: &'a ReadRequestView<'a>) -> Gets<'a, F> {
        tracing::debug!(shard = self.shard, "Received read request");
        Gets {
            sm: &self.sm,
            requests: request.gets.iter(),
            buf: GetBuf::new(),
            index_buf: IndexGetBuf::default(),
            response: GetResponse::default(),
        }
    }

    /// The keys in the range of `request`, as Go's `List`, through the index that it names,
    /// if any.
    ///
    /// # Errors
    ///
    /// Those of the database.
    pub async fn list(&self, request: &ListRequestView<'_>) -> Result<Keys<'_, F>, ShardError> {
        tracing::debug!(
            shard = self.shard,
            start_inclusive = %request.start_inclusive.escape_ascii(),
            end_exclusive = %request.end_exclusive.escape_ascii(),
            "Received list request"
        );
        let it = if request.secondary_index_name.is_some() {
            KeyIter::Index(secondary_index_list(&self.sm, request).await?)
        } else {
            KeyIter::Records(self.sm.list(request).await?)
        };
        Ok(Keys {
            it,
            given: false,
            reader: PhantomData,
        })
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
    ) -> Result<Records<'_, F>, ShardError> {
        tracing::debug!(
            shard = self.shard,
            start_inclusive = %request.start_inclusive.escape_ascii(),
            end_exclusive = %request.end_exclusive.escape_ascii(),
            "Received range-scan request"
        );
        let it = if request.secondary_index_name.is_some() {
            RecordIter::Index(secondary_index_range_scan(&self.sm, request).await?)
        } else {
            let it = self.sm.range_scan(request).await?;
            RecordIter::Records(it, GetResponse::default())
        };
        Ok(Records {
            it,
            given: false,
            reader: PhantomData,
        })
    }

    /// The last key of the sequence `key`, as Go's `GetSequenceUpdates`: first the one that
    /// the database holds, if any, then the key of every write that commits one, of those
    /// that came meanwhile only the last.
    ///
    /// # Errors
    ///
    /// Those of the read of the last key.
    pub async fn sequence_updates(&self, key: &[u8]) -> Result<SequenceWaiter, ShardError> {
        tracing::debug!(
            shard = self.shard,
            key = %key.escape_ascii(),
            "Received get sequence updates request"
        );
        Ok(self.sm.get_sequence_updates(key).await?)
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
            Some(offset) => match self.sm.trimmed_notifications_offset() {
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
        let mut batches = NotificationBatches::default();
        batches.push(offset, confirmation.encode_to_vec(), 0);
        Ok(Subscription {
            shard,
            sm: self.sm.clone(),
            reader: self.sm.notifications_reader(offset.wrapping_add(1)),
            batches,
            confirmed: false,
        })
    }

    /// Runs `stream`, of a client, until it ends, or the shard follows another leader, or
    /// closes, as Go's calls that monitor the context of the leader.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`]: the shard ended the stream.
    pub async fn until_ended<T>(&self, stream: impl Future<Output = T>) -> Result<T, ShardError> {
        self.sm.until_ended(stream).await
    }
}

/// The records of the gets of a read, in the order of the gets, each through its index if it
/// names one.
#[derive(Debug)]
pub struct Gets<'a, F: Fs> {
    sm: &'a StateMachine<F>,
    requests: slice::Iter<'a, GetRequestView<'a>>,
    buf: GetBuf,
    index_buf: IndexGetBuf,
    /// A get writes every field of it, in the buffers that the gets before it grew (D39).
    response: GetResponse,
}

impl<F: Fs> Gets<'_, F> {
    /// Reads the next record, or none after the last get.
    ///
    /// # Errors
    ///
    /// Those of the database.
    pub async fn next(&mut self) -> Result<Option<&GetResponse>, ShardError> {
        let Some(get) = self.requests.next() else {
            return Ok(None);
        };
        if get.secondary_index_name.is_some() {
            secondary_index_get(self.sm, get, &mut self.index_buf, &mut self.response).await?;
        } else {
            self.sm.get(get, &mut self.buf, &mut self.response).await?;
        }
        Ok(Some(&self.response))
    }
}

/// The keys of a list, in their order.
#[derive(Debug)]
pub struct Keys<'a, F: Fs> {
    it: KeyIter<F>,
    /// Whether `next` gave the key that the iterator is on.
    given: bool,
    /// It keeps the database open.
    reader: PhantomData<&'a Reader<F>>,
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "a list has one, on its own frame: a box would take an allocation"
)]
enum KeyIter<F: Fs> {
    Records(ListIter<F>),
    Index(IndexListIter<F>),
}

impl<F: Fs> Keys<'_, F> {
    /// The next key, or none after the last one.
    ///
    /// # Errors
    ///
    /// Those of the database.
    pub async fn next(&mut self) -> Result<Option<&[u8]>, ShardError> {
        let moves = mem::replace(&mut self.given, true);
        match &mut self.it {
            KeyIter::Records(it) => {
                if moves {
                    it.next().await?;
                }
                Ok(it.is_valid().then(|| it.key()))
            }
            KeyIter::Index(it) => {
                if moves {
                    it.next().await?;
                }
                Ok(it.is_valid().then(|| it.key()))
            }
        }
    }
}

/// The records of a range scan, in their order.
#[derive(Debug)]
pub struct Records<'a, F: Fs> {
    it: RecordIter<F>,
    /// Whether `next` gave the record that the iterator is on.
    given: bool,
    /// It keeps the database open.
    reader: PhantomData<&'a Reader<F>>,
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "a scan has one, on its own frame: a box would take an allocation"
)]
enum RecordIter<F: Fs> {
    /// With the record that it is on, which writes every field, in the buffers that the
    /// records before it grew (D39).
    Records(RangeScanIter<F>, GetResponse),
    Index(IndexRangeScanIter<F>),
}

impl<F: Fs> Records<'_, F> {
    /// The next record, or none after the last one.
    ///
    /// # Errors
    ///
    /// Those of the database.
    pub async fn next(&mut self) -> Result<Option<&GetResponse>, ShardError> {
        let moves = mem::replace(&mut self.given, true);
        match &mut self.it {
            RecordIter::Records(it, record) => {
                if moves {
                    it.next().await?;
                }
                if !it.is_valid() {
                    return Ok(None);
                }
                it.record(record)?;
                Ok(Some(record))
            }
            RecordIter::Index(it) => {
                if moves {
                    it.next().await?;
                }
                Ok(it.is_valid().then(|| it.record()))
            }
        }
    }
}

/// A subscription to the notifications of a shard.
#[derive(Debug)]
pub struct Subscription<F: Fs> {
    shard: i64,
    sm: StateMachine<F>,
    reader: NotificationsReader,
    batches: NotificationBatches,
    /// Whether `next` gave the first batch, which tells the client where it starts.
    confirmed: bool,
}

impl<F: Fs> Subscription<F> {
    /// The next batches, encoded, each with its offset, once the writes commit some. The
    /// first one is empty, at the offset that the subscription starts after.
    ///
    /// # Errors
    ///
    /// Those of the database, as when a term disables the notifications.
    pub async fn next(&mut self) -> Result<&NotificationBatches, ShardError> {
        if !mem::replace(&mut self.confirmed, true) {
            return Ok(&self.batches);
        }
        let (reader, batches) = (&mut self.reader, &mut self.batches);
        loop {
            reader.wait().await?;
            if self.sm.read_next_notifications(reader, batches).await? {
                break;
            }
        }
        tracing::debug!(
            shard = self.shard,
            list_size = batches.len(),
            "Got a new list of notification batches"
        );
        Ok(batches)
    }
}
