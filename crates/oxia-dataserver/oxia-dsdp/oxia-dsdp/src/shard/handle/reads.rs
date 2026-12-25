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

//! The reads of the clients, and their subscriptions.

use buffa::Message;
use oxia_db::kvstore::GetBuf;
use oxia_db::{NotificationBatches, SequenceWaiter};
use oxia_proto::io::oxia::proto::v1::{
    GetResponse, GetSequenceUpdatesRequestView, ListRequestView, NotificationBatch,
    NotificationsRequestView, RangeScanRequestView, ReadRequestView,
};
use oxia_proto::replication::Feature;
use roble::Fs;

use super::ShardHandle;
use crate::controller::lead::{
    IndexGetBuf, secondary_index_get, secondary_index_list, secondary_index_range_scan,
};
use crate::error::ShardError;
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::shard::ShardRole;
use crate::sm::StateMachine;

/// The last key of a sequence, as it changes, until the shard follows another leader, or
/// closes.
#[derive(Debug)]
pub struct SequenceUpdates<F: Fs> {
    // Dropped before the database that ends it
    waiter: SequenceWaiter,
    sm: StateMachine<F>,
}

impl<F: Fs + 'static> SequenceUpdates<F> {
    /// Waits for a key that it didn't receive, and swaps it into `key`. Returns `false`,
    /// with `key` as it was, once the updates end.
    pub async fn receive(&mut self, key: &mut Vec<u8>) -> bool {
        let received = self.sm.until_ended(self.waiter.receive(key));
        received.await.unwrap_or(false)
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardHandle<F, R> {
    /// The database of the shard that leads, for a read, which goes on past the gate: a new
    /// term doesn't wait for it, and the close of the database does.
    async fn reader(&self) -> Result<StateMachine<F>, ShardError> {
        let place = self.place.read().await;
        Ok(place.leader()?.storage().sm.clone())
    }

    /// Whether the shard leads, and its database enabled `feature`.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`]: the shard doesn't lead.
    pub async fn is_feature_enabled(&self, feature: Feature) -> Result<bool, ShardError> {
        Ok(self.reader().await?.features().contains(feature))
    }

    /// Reads the records of the gets of `request`, in their order, as Go's `Read`: each goes
    /// to `on_next`, through its index if it names one.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    /// - Those of the database, and those of `on_next`, which end the read.
    pub async fn read(
        &self,
        request: &ReadRequestView<'_>,
        mut on_next: impl AsyncFnMut(&GetResponse) -> Result<(), ShardError>,
    ) -> Result<(), ShardError> {
        let db = self.reader().await?;
        tracing::debug!(shard = self.shard(), "Received read request");
        let mut buf = GetBuf::new();
        let mut index_buf = IndexGetBuf::default();
        // A get writes every field of the response, in the buffers that the gets before it
        // grew (D39)
        let mut response = GetResponse::default();
        for get in request.gets.iter() {
            if get.secondary_index_name.is_some() {
                secondary_index_get(&db, get, &mut index_buf, &mut response).await?;
            } else {
                db.get(get, &mut buf, &mut response).await?;
            }
            on_next(&response).await?;
        }
        Ok(())
    }

    /// Lists the keys of `request`, in their order, as Go's `List`: each goes to `on_next`,
    /// through its index if it names one.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    /// - Those of the database, and those of `on_next`, which end the list.
    pub async fn list(
        &self,
        request: &ListRequestView<'_>,
        mut on_next: impl AsyncFnMut(&[u8]) -> Result<(), ShardError>,
    ) -> Result<(), ShardError> {
        let db = self.reader().await?;
        tracing::debug!(
            shard = self.shard(),
            start_inclusive = %request.start_inclusive.escape_ascii(),
            end_exclusive = %request.end_exclusive.escape_ascii(),
            "Received list request"
        );
        if request.secondary_index_name.is_some() {
            let mut it = secondary_index_list(&db, request).await?;
            while it.is_valid() {
                on_next(it.key()).await?;
                it.next().await?;
            }
        } else {
            let mut it = db.list(request).await?;
            while it.is_valid() {
                on_next(it.key()).await?;
                it.next().await?;
            }
        }
        Ok(())
    }

    /// Scans the records of `request`, in their order, as Go's `RangeScan`: each goes to
    /// `on_next`, through its index if it names one.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    /// - Those of the database, and those of `on_next`, which end the scan.
    pub async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
        mut on_next: impl AsyncFnMut(&GetResponse) -> Result<(), ShardError>,
    ) -> Result<(), ShardError> {
        let db = self.reader().await?;
        tracing::debug!(
            shard = self.shard(),
            start_inclusive = %request.start_inclusive.escape_ascii(),
            end_exclusive = %request.end_exclusive.escape_ascii(),
            "Received range-scan request"
        );
        if request.secondary_index_name.is_some() {
            let mut it = secondary_index_range_scan(&db, request).await?;
            while it.is_valid() {
                on_next(it.record()).await?;
                it.next().await?;
            }
        } else {
            let mut it = db.range_scan(request).await?;
            // A record writes every field of the response, in the buffers that the records
            // before it grew (D39)
            let mut response = GetResponse::default();
            while it.is_valid() {
                it.record(&mut response)?;
                on_next(&response).await?;
                it.next().await?;
            }
        }
        Ok(())
    }

    /// Runs `call`, of a client, until the shard follows another leader, or closes, as Go's
    /// calls that monitor the context of the leader.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    /// - [`ShardError::Closed`]: the shard ended the call.
    pub async fn until_closed<T>(&self, call: impl Future<Output = T>) -> Result<T, ShardError> {
        let sm = self.reader().await?;
        sm.until_ended(call).await
    }

    /// The updates of the last key of the sequence of `request`, as Go's
    /// `GetSequenceUpdates`: first the last key that the database holds, if any, then the
    /// key of every write that commits one.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    /// - Those of the read of the last key.
    pub async fn get_sequence_updates(
        &self,
        request: &GetSequenceUpdatesRequestView<'_>,
    ) -> Result<SequenceUpdates<F>, ShardError> {
        let sm = self.reader().await?;
        tracing::debug!(
            shard = self.shard(),
            key = %request.key.escape_ascii(),
            "Received get sequence updates request"
        );
        let waiter = sm.get_sequence_updates(request.key.as_ref()).await?;
        Ok(SequenceUpdates { waiter, sm })
    }

    /// Sends the notification batches of the shard to `on_next`, encoded, as Go's
    /// `GetNotifications`: first an empty batch at the offset that the subscription starts
    /// after, then each batch after it, as the writes commit them, with its offset. The
    /// subscription starts after the request's offset, or after the batches that the
    /// retention deleted after it, or after the commit offset when the request has none.
    ///
    /// It goes on across the terms that this member leads, until the shard follows another
    /// leader, or closes, or `on_next` fails.
    ///
    /// # Errors
    ///
    /// - [`ShardError::NotLeader`]: the shard doesn't lead.
    /// - [`ShardError::NotificationsNotEnabled`]: the term has no notifications.
    /// - [`ShardError::Closed`]: the shard ended the subscription.
    /// - Those of the database, as when a term disables the notifications, and those of
    ///   `on_next`.
    pub async fn get_notifications(
        &self,
        request: &NotificationsRequestView<'_>,
        on_next: impl AsyncFnMut(i64, &[u8]) -> Result<(), ShardError>,
    ) -> Result<(), ShardError> {
        let (sm, offset) = {
            let place = self.place.read().await;
            let storage = place.leader()?.storage();
            if !storage.options.notifications_enabled {
                return Err(ShardError::NotificationsNotEnabled);
            }
            let offset = match request.start_offset_exclusive {
                Some(offset) => offset.max(storage.sm.trimmed_notifications_offset()),
                None => storage.watches.commit_offset(),
            };
            (storage.sm.clone(), offset)
        };
        let dispatched = self.dispatch_notifications(&sm, offset, on_next);
        sm.until_ended(dispatched).await?
    }

    async fn dispatch_notifications(
        &self,
        sm: &StateMachine<F>,
        offset: i64,
        mut on_next: impl AsyncFnMut(i64, &[u8]) -> Result<(), ShardError>,
    ) -> Result<(), ShardError> {
        let shard = self.shard();
        tracing::debug!(shard, offset, "Sending first dummy notification");
        let confirmation = NotificationBatch {
            shard,
            offset,
            ..NotificationBatch::default()
        };
        on_next(offset, &confirmation.encode_to_vec()).await?;
        let mut reader = sm.notifications_reader(offset.wrapping_add(1));
        let mut batches = NotificationBatches::default();
        loop {
            reader.wait().await?;
            let read = sm.read_next_notifications(&mut reader, &mut batches);
            if !read.await? {
                continue;
            }
            tracing::debug!(
                shard,
                list_size = batches.len(),
                "Got a new list of notification batches"
            );
            for (offset, batch) in batches.iter() {
                on_next(offset, batch).await?;
            }
        }
    }
}
