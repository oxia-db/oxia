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

use std::cell::{Cell, RefCell};
use std::future::{Future, poll_fn};
use std::mem;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use buffa::{Message, MessageView};
use bytes::Bytes;
use oxia_common::metric::LatencyHistogram;
use oxia_proto::replication::{Ack, AppendView, LogEntry};
use oxia_runtime::{JoinHandle, Runtime};
use roble::Fs;
use tokio::sync::{Notify, watch};

use super::appended_entries::AppendedEntries;
use super::follower_controller::FollowerError;
use crate::db::INVALID_TERM;
use crate::router::stream::{ShardEnd, ToShard};
use crate::wal::Wal;

/// The request messages that a replication stream has in flight, which the
/// router reads ahead of the appends.
const REPLICATE_CREDIT: u32 = 64;

pub(super) struct LogSynchronizerParams<F: Fs> {
    pub(super) namespace: String,
    pub(super) shard: i64,
    pub(super) term: i64,
    pub(super) runtime: Runtime,
    pub(super) wal: Rc<Wal<F>>,
    pub(super) advertised_commit_offset: Rc<Cell<i64>>,
    pub(super) last_appended_offset: Rc<Cell<i64>>,
    pub(super) state_applier_cond: Rc<Notify>,
    pub(super) stream: ShardEnd,
    pub(super) on_append: Box<dyn Fn()>,
    pub(super) write_latency: Rc<LatencyHistogram>,
}

pub(super) struct LogSynchronizer<F: Fs> {
    namespace: String,
    shard: i64,
    term: i64,
    wal: Rc<Wal<F>>,
    advertised_commit_offset: Rc<Cell<i64>>,
    last_appended_offset: Rc<Cell<i64>>,
    state_applier_cond: Rc<Notify>,
    on_append: Box<dyn Fn()>,
    runtime: Runtime,
    write_latency: Rc<LatencyHistogram>,
    stream: RefCell<Option<Rc<ShardEnd>>>,
    sync_cond: Notify,
    cancel: watch::Sender<bool>,
    closed: Cell<bool>,
    stopped: watch::Sender<bool>,
    finish: RefCell<Option<Result<(), FollowerError>>>,
    finished: Notify,
    tasks: RefCell<Vec<JoinHandle<()>>>,
    cumulative_acks: Cell<bool>,
    re_ack_offsets: RefCell<Vec<i64>>,
    pub(super) appended: RefCell<AppendedEntries>,
}

impl<F: Fs + 'static> LogSynchronizer<F> {
    pub(super) fn new(params: LogSynchronizerParams<F>) -> Rc<Self> {
        let stream = Rc::new(params.stream);
        stream.grant(REPLICATE_CREDIT);
        let ls = Rc::new(LogSynchronizer {
            namespace: params.namespace,
            shard: params.shard,
            term: params.term,
            wal: params.wal,
            advertised_commit_offset: params.advertised_commit_offset,
            last_appended_offset: params.last_appended_offset,
            state_applier_cond: params.state_applier_cond,
            on_append: params.on_append,
            runtime: params.runtime.clone(),
            write_latency: params.write_latency,
            stream: RefCell::new(Some(Rc::clone(&stream))),
            sync_cond: Notify::new(),
            cancel: watch::Sender::new(false),
            closed: Cell::new(false),
            stopped: watch::Sender::new(false),
            finish: RefCell::new(None),
            finished: Notify::new(),
            tasks: RefCell::new(Vec::new()),
            cumulative_acks: Cell::new(false),
            re_ack_offsets: RefCell::new(Vec::new()),
            appended: RefCell::new(AppendedEntries::new()),
        });
        let appender = {
            let (ls, stream) = (Rc::clone(&ls), Rc::clone(&stream));
            params.runtime.spawn(async move {
                let result = ls.bg_appender(&stream).await;
                ls.push_finish(result);
            })
        };
        let syncer = {
            let ls = Rc::clone(&ls);
            params.runtime.spawn(async move {
                let result = ls.bg_syncer(&stream).await;
                ls.push_finish(result);
            })
        };
        ls.tasks.borrow_mut().extend([appender, syncer]);
        ls
    }

    pub(super) async fn sync(&self) -> Result<(), FollowerError> {
        loop {
            if let Some(result) = self.finish.borrow_mut().take() {
                return result;
            }
            self.finished.notified().await;
        }
    }

    /// Waits for the end of the stream, then closes it, and returns the
    /// stream, for its status.
    pub(super) async fn sync_and_close(&self) -> (Result<(), FollowerError>, ShardEnd) {
        let result = self.sync().await;
        self.close().await;
        let stream = self
            .stream
            .borrow_mut()
            .take()
            .and_then(Rc::into_inner)
            .expect("the tasks of the stream ended");
        (result, stream)
    }

    pub(super) fn is_valid(&self) -> bool {
        !self.closed.get()
    }

    /// Closes the stream: it waits for its tasks to end, as Go waits for its
    /// goroutines. A close while another runs waits for that one.
    pub(super) async fn close(&self) {
        if self.closed.replace(true) {
            let mut stopped = self.stopped.subscribe();
            let _ = stopped.wait_for(|stopped| *stopped).await;
            return;
        }
        self.cancel.send_replace(true);
        self.push_finish(Err(FollowerError::Canceled));
        let tasks = mem::take(&mut *self.tasks.borrow_mut());
        for task in tasks {
            task.await;
        }
        self.appended.borrow_mut().clear();
        self.stopped.send_replace(true);
    }

    fn push_finish(&self, result: Result<(), FollowerError>) {
        let mut finish = self.finish.borrow_mut();
        if finish.is_none() {
            *finish = Some(result);
            self.finished.notify_one();
        }
    }

    async fn bg_appender(&self, stream: &ShardEnd) -> Result<(), FollowerError> {
        loop {
            match unless_canceled(&self.cancel, stream.next()).await {
                None | Some(ToShard::Cancel) => return Err(FollowerError::Canceled),
                Some(ToShard::HalfClose) => return Ok(()),
                Some(ToShard::Message(message)) => {
                    let request =
                        AppendView::decode_view(&message).map_err(FollowerError::InvalidMessage)?;
                    self.append0(&request).await?;
                    stream.grant(1);
                }
            }
        }
    }

    async fn append0(&self, req: &AppendView<'_>) -> Result<(), FollowerError> {
        let timer = self.write_latency.timer(&self.runtime);
        let appended = self.append(req).await;
        timer.done();
        appended
    }

    async fn append(&self, req: &AppendView<'_>) -> Result<(), FollowerError> {
        if req.term != INVALID_TERM && req.term != self.term {
            return Err(FollowerError::InvalidTerm {
                term: req.term,
                current: self.term,
            });
        }

        self.cumulative_acks.set(req.cumulative_acks_supported);

        let Some(entry) = req.entry.as_option() else {
            tracing::debug!(
                namespace = self.namespace,
                shard = self.shard,
                commit_offset = req.commit_offset,
                "Received commit-offset advertisement"
            );
            self.advertised_commit_offset.set(req.commit_offset);
            self.sync_cond.notify_one();
            return Ok(());
        };

        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            commit_offset = req.commit_offset,
            offset = entry.offset,
            "Add entry"
        );

        (self.on_append)();

        let last_appended_offset = self.last_appended_offset.get();
        if entry.offset <= last_appended_offset {
            tracing::debug!(
                namespace = self.namespace,
                shard = self.shard,
                commit_offset = req.commit_offset,
                offset = entry.offset,
                "Ignoring duplicated entry"
            );
            if entry.offset <= self.wal.last_offset() {
                self.re_ack_offsets.borrow_mut().push(entry.offset);
            }
            self.sync_cond.notify_one();
            return Ok(());
        }

        if entry.offset != last_appended_offset + 1 {
            return Err(FollowerError::InvalidNextOffset {
                offset: entry.offset,
                last: last_appended_offset,
            });
        }

        let entry = LogEntry {
            term: entry.term,
            offset: entry.offset,
            value: entry.value.to_vec(),
            timestamp: entry.timestamp,
            ..LogEntry::default()
        };
        let entry_crc = self
            .wal
            .append_async(&entry, req.previous_entry_crc)
            .await?;
        let offset = entry.offset;
        self.appended.borrow_mut().add(entry, entry_crc);

        self.advertised_commit_offset.set(req.commit_offset);
        self.last_appended_offset.set(offset);

        self.sync_cond.notify_one();
        Ok(())
    }

    async fn bg_syncer(&self, stream: &ShardEnd) -> Result<(), FollowerError> {
        loop {
            if unless_canceled(&self.cancel, self.sync_cond.notified())
                .await
                .is_none()
            {
                return Err(FollowerError::Canceled);
            }
            let old_head_offset = self.wal.last_offset();
            self.wal.sync().await?;
            let new_head_offset = self.wal.last_offset();
            self.send_acks(stream, old_head_offset, new_head_offset)
                .await?;
            self.state_applier_cond.notify_one();
        }
    }

    async fn send_acks(
        &self,
        stream: &ShardEnd,
        old_head_offset: i64,
        new_head_offset: i64,
    ) -> Result<(), FollowerError> {
        let re_acks = mem::take(&mut *self.re_ack_offsets.borrow_mut());

        if self.cumulative_acks.get() {
            if re_acks.is_empty() && new_head_offset <= old_head_offset {
                return Ok(());
            }
            return self.send_ack(stream, new_head_offset).await;
        }

        for offset in re_acks {
            self.send_ack(stream, offset).await?;
        }
        for offset in old_head_offset + 1..=new_head_offset {
            self.send_ack(stream, offset).await?;
        }
        Ok(())
    }

    async fn send_ack(&self, stream: &ShardEnd, offset: i64) -> Result<(), FollowerError> {
        let ack = Ack {
            offset,
            ..Ack::default()
        };
        let message = Bytes::from(ack.encode_to_vec());
        match unless_canceled(&self.cancel, stream.send(message)).await {
            Some(Ok(())) => Ok(()),
            Some(Err(_)) | None => Err(FollowerError::Canceled),
        }
    }
}

/// Runs `future` until it ends, or `cancel` is set, as a select on Go's context.
pub(super) async fn unless_canceled<T>(
    cancel: &watch::Sender<bool>,
    future: impl Future<Output = T>,
) -> Option<T> {
    let mut cancel = cancel.subscribe();
    let mut canceled = pin!(cancel.wait_for(|canceled| *canceled));
    let mut future = pin!(future);
    poll_fn(|cx| {
        if canceled.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        future.as_mut().poll(cx).map(Some)
    })
    .await
}

#[cfg(test)]
mod tests;
