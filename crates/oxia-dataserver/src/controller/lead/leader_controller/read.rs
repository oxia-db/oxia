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

//! The reads, and the notifications.

use std::cell::Cell;
use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;

use buffa::Message;
use oxia_proto::io::oxia::proto::v1::{
    GetResponse, GetSequenceUpdatesRequestView, ListRequestView, NotificationBatch,
    NotificationsRequestView, RangeScanRequestView, ReadRequestView,
};
use oxia_proto::replication::ServingStatus;
use roble::Fs;
use tokio::sync::Notify;

use super::error::LeaderError;
use super::leader_controller::LeaderController;
use crate::controller::lead::secondary_indexes::{
    IndexGetBuf, secondary_index_get, secondary_index_list, secondary_index_range_scan,
};
use crate::db::kvstore::GetBuf;
use crate::db::{NotificationBatches, SequenceWaiter};
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::wal::INVALID_OFFSET;

/// The reads in flight, which the close of the shard waits for, as Go's
/// `waitGroup`.
#[derive(Debug, Default)]
pub(super) struct Reads {
    count: Cell<usize>,
    idle: Notify,
    closed: Notify,
}

impl Reads {
    pub(super) fn close(&self) {
        self.closed.notify_waiters();
    }

    /// Runs `read` until the shard closes, as Go's streams end with the
    /// context of the leader: it then fails with [`LeaderError::Closed`].
    async fn until_closed<T>(
        &self,
        read: impl Future<Output = Result<T, LeaderError>>,
    ) -> Result<T, LeaderError> {
        let mut closed = pin!(self.closed.notified());
        closed.as_mut().enable();
        let mut read = pin!(read);
        poll_fn(|cx| match read.as_mut().poll(cx) {
            Poll::Ready(result) => Poll::Ready(result),
            Poll::Pending => closed.as_mut().poll(cx).map(|()| Err(LeaderError::Closed)),
        })
        .await
    }

    pub(super) async fn wait_idle(&self) {
        loop {
            let idle = pin!(self.idle.notified());
            if self.count.get() == 0 {
                return;
            }
            idle.await;
        }
    }
}

pub(super) struct ReadGuard<'a>(&'a Reads);

impl Drop for ReadGuard<'_> {
    fn drop(&mut self) {
        let count = self.0.count.get() - 1;
        self.0.count.set(count);
        if count == 0 {
            self.0.idle.notify_waiters();
        }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    /// Starts a read of the shard, which its caller has let through the gate
    /// of the role.
    fn start_read(&self) -> Result<ReadGuard<'_>, LeaderError> {
        if self.state.borrow().status != ServingStatus::LEADER {
            return Err(LeaderError::NotLeader);
        }
        self.reads.count.set(self.reads.count.get() + 1);
        Ok(ReadGuard(&self.reads))
    }

    /// Starts a read through the gate of the role, as Go's `Read`, `List` and
    /// `RangeScan` check the status under the read lock: a read that comes
    /// during a change of term or role waits for it, and sees its result. The
    /// read goes on past the gate, which the next change of role waits for.
    async fn start_gated_read(&self) -> Result<ReadGuard<'_>, LeaderError> {
        let _role = self.role.read().await;
        self.start_read()
    }

    /// Reads the records of the gets of `request`, in their order, as Go's
    /// `Read`: each goes to `on_next`, through its index if it names one.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - Those of the database, and those of `on_next`, which end the read.
    pub async fn read(
        &self,
        request: &ReadRequestView<'_>,
        mut on_next: impl AsyncFnMut(&GetResponse) -> Result<(), LeaderError>,
    ) -> Result<(), LeaderError> {
        let _read = self.start_gated_read().await?;
        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            term = self.term(),
            "Received read request"
        );
        let mut buf = GetBuf::new();
        let mut index_buf = IndexGetBuf::default();
        // A get writes every field of the response, in the buffers that the
        // gets before it grew (D39)
        let mut response = GetResponse::default();
        for get in request.gets.iter() {
            if get.secondary_index_name.is_some() {
                secondary_index_get(&*self.db()?, get, &mut index_buf, &mut response).await?;
            } else {
                self.db()?.get(get, &mut buf, &mut response).await?;
            }
            on_next(&response).await?;
        }
        Ok(())
    }

    /// Sends the notification batches of the shard to `on_next`, encoded, as
    /// Go's `GetNotifications`: first an empty batch at the offset that the
    /// subscription starts after, then each batch after it, as the writes
    /// commit them, with its offset. The subscription starts after the
    /// request's offset, or after the batches that the retention deleted
    /// after it, or after the commit offset when the request has none.
    ///
    /// It goes on across the terms, until the shard closes, or `on_next`
    /// fails.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - [`LeaderError::NotificationsNotEnabled`]: the term has no
    ///   notifications.
    /// - [`LeaderError::Closed`]: the shard closed.
    /// - Those of the database, as when a term disables the notifications,
    ///   and those of `on_next`.
    pub async fn get_notifications(
        &self,
        request: &NotificationsRequestView<'_>,
        mut on_next: impl AsyncFnMut(i64, &[u8]) -> Result<(), LeaderError>,
    ) -> Result<(), LeaderError> {
        let (_read, db, offset) = {
            let _role = self.role.read().await;
            let read = self.start_read()?;
            let state = self.state.borrow();
            if !state.term_options.notifications_enabled {
                return Err(LeaderError::NotificationsNotEnabled);
            }
            let db = self.db()?;
            let offset = match request.start_offset_exclusive {
                Some(offset) => {
                    let trimmed = db.trimmed_notifications_offset();
                    if trimmed >= 0 && trimmed > offset {
                        trimmed
                    } else {
                        offset
                    }
                }
                None => state
                    .leading
                    .as_ref()
                    .map_or(INVALID_OFFSET, |leading| leading.tracker.commit_offset()),
            };
            (read, db, offset)
        };
        let dispatch = async {
            tracing::debug!(
                namespace = self.namespace,
                shard = self.shard,
                offset,
                "Sending first dummy notification"
            );
            let confirmation = NotificationBatch {
                shard: self.shard,
                offset,
                ..NotificationBatch::default()
            };
            on_next(offset, &confirmation.encode_to_vec()).await?;
            let mut reader = db.notifications_reader(offset.wrapping_add(1));
            let mut batches = NotificationBatches::default();
            loop {
                reader.wait().await?;
                if !db
                    .read_next_notifications(&mut reader, &mut batches)
                    .await?
                {
                    continue;
                }
                tracing::debug!(
                    namespace = self.namespace,
                    shard = self.shard,
                    term = self.term(),
                    list_size = batches.len(),
                    "Got a new list of notification batches"
                );
                for (offset, batch) in batches.iter() {
                    on_next(offset, batch).await?;
                }
            }
        };
        self.reads.until_closed(dispatch).await
    }

    /// Runs `call` until the shard closes, as Go's calls that monitor the
    /// context of the leader.
    ///
    /// # Errors
    ///
    /// [`LeaderError::Closed`]: the shard closed first.
    pub async fn until_closed<T>(&self, call: impl Future<Output = T>) -> Result<T, LeaderError> {
        self.reads.until_closed(async { Ok(call.await) }).await
    }

    /// A waiter of the last key of the sequence of `request`, as Go's
    /// `GetSequenceUpdates`: it gets the last key that the database holds, if
    /// any, then the key of every write that commits one, until the shard
    /// closes.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - Those of the read of the last key.
    pub async fn get_sequence_updates(
        &self,
        request: &GetSequenceUpdatesRequestView<'_>,
    ) -> Result<SequenceWaiter, LeaderError> {
        let _role = self.role.read().await;
        let term = {
            let state = self.state.borrow();
            if state.status != ServingStatus::LEADER {
                return Err(LeaderError::NotLeader);
            }
            state.term
        };
        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            term,
            key = %request.key.escape_ascii(),
            "Received get sequence updates request"
        );
        Ok(self
            .db()?
            .get_sequence_updates(request.key.as_ref())
            .await?)
    }

    /// Lists the keys of `request`, in their order, as Go's `List`: each goes
    /// to `on_next`, through its index if it names one.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - Those of the database, and those of `on_next`, which end the list.
    pub async fn list(
        &self,
        request: &ListRequestView<'_>,
        mut on_next: impl AsyncFnMut(&[u8]) -> Result<(), LeaderError>,
    ) -> Result<(), LeaderError> {
        let _read = self.start_gated_read().await?;
        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            term = self.term(),
            start_inclusive = %request.start_inclusive.escape_ascii(),
            end_exclusive = %request.end_exclusive.escape_ascii(),
            "Received list request"
        );
        if request.secondary_index_name.is_some() {
            let mut it = secondary_index_list(&*self.db()?, request).await?;
            while it.is_valid() {
                on_next(it.key()).await?;
                it.next().await?;
            }
        } else {
            let mut it = self.db()?.list(request).await?;
            while it.is_valid() {
                on_next(it.key()).await?;
                it.next().await?;
            }
        }
        Ok(())
    }

    /// Scans the records of `request`, in their order, as Go's `RangeScan`:
    /// each goes to `on_next`, through its index if it names one.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - Those of the database, and those of `on_next`, which end the scan.
    pub async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
        mut on_next: impl AsyncFnMut(&GetResponse) -> Result<(), LeaderError>,
    ) -> Result<(), LeaderError> {
        let _read = self.start_gated_read().await?;
        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            term = self.term(),
            start_inclusive = %request.start_inclusive.escape_ascii(),
            end_exclusive = %request.end_exclusive.escape_ascii(),
            "Received range-scan request"
        );
        if request.secondary_index_name.is_some() {
            let mut it = secondary_index_range_scan(&*self.db()?, request).await?;
            while it.is_valid() {
                on_next(it.record()).await?;
                it.next().await?;
            }
        } else {
            let mut it = self.db()?.range_scan(request).await?;
            // A record writes every field of the response, in the buffers that
            // the records before it grew (D39)
            let mut response = GetResponse::default();
            while it.is_valid() {
                it.record(&mut response)?;
                on_next(&response).await?;
                it.next().await?;
            }
        }
        Ok(())
    }
}
