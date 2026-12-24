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

//! The replication stream of a follower: it appends the entries that the
//! leader sends, and acknowledges them once durable.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::mem;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use buffa::{Message, MessageView};
use fanwal::Append;
use oxia_metrics::LatencyHistogram;
use oxia_proto::replication::{Ack, AppendView, LogEntry};
use oxia_rt::{JoinHandle, Runtime};
use tokio::sync::{Notify, watch};

use super::appended_entries::AppendedEntries;
use super::log::{last_offset, start_log};
use crate::error::{FollowerError, WalError};
use crate::wal::{
    FlushDatabase, LogStart, ShardHooks, ShardLog, WalFailure, WalOptions, appended_crc,
    set_committed,
};
use fanwal::{Buffer, CommitWatch, Log};
use oxia_db::INVALID_TERM;
use oxia_dsapi::stream::{Replies, Requests};

pub(super) struct LogSynchronizerParams<D> {
    pub(super) namespace: String,
    pub(super) shard: i64,
    pub(super) term: i64,
    pub(super) runtime: Runtime,
    /// The log, which the follower shares, and what opens it again.
    pub(super) wal: Rc<RefCell<Option<Log>>>,
    pub(super) wal_options: WalOptions,
    pub(super) wal_buffer: Buffer,
    pub(super) wal_hooks: ShardHooks<D>,
    pub(super) applied: CommitWatch,
    pub(super) quorum: CommitWatch,
    pub(super) wal_failure: WalFailure,
    /// The offset of the last entry applied to the database.
    pub(super) commit_offset: Rc<Cell<i64>>,
    pub(super) advertised_commit_offset: Rc<Cell<i64>>,
    pub(super) last_appended_offset: Rc<Cell<i64>>,
    pub(super) state_applier_cond: Rc<Notify>,
    pub(super) requests: Requests,
    pub(super) replies: Replies,
    pub(super) on_append: Box<dyn Fn()>,
    pub(super) write_latency: Rc<LatencyHistogram>,
}

/// An entry appended to the log, and not durable yet.
struct Pending {
    append: Append,
    entry: LogEntry,
}

pub(super) struct LogSynchronizer<D> {
    namespace: String,
    shard: i64,
    term: i64,
    wal: Rc<RefCell<Option<Log>>>,
    wal_options: WalOptions,
    wal_buffer: Buffer,
    wal_hooks: ShardHooks<D>,
    applied: CommitWatch,
    quorum: CommitWatch,
    wal_failure: WalFailure,
    commit_offset: Rc<Cell<i64>>,
    advertised_commit_offset: Rc<Cell<i64>>,
    last_appended_offset: Rc<Cell<i64>>,
    state_applier_cond: Rc<Notify>,
    on_append: Box<dyn Fn()>,
    write_latency: Rc<LatencyHistogram>,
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
    /// The entries appended, which the syncer waits for in their order.
    pending: RefCell<VecDeque<Pending>>,
    /// The offset of the last entry that the stream made durable, as their
    /// appends resolve: what it acks, and what the log keeps once committed.
    durable_offset: Cell<i64>,
    /// Whether the stream appended an entry yet: a log that holds none starts
    /// over at the first.
    started: Cell<bool>,
    /// Whether an append failed: the stream appends no more.
    broken: Cell<bool>,
    encoded: RefCell<Vec<u8>>,
}

impl<D: FlushDatabase + Clone + 'static> LogSynchronizer<D> {
    pub(super) fn new(params: LogSynchronizerParams<D>) -> Rc<Self> {
        let durable_offset = last_offset(&params.wal);
        let ls = Rc::new(LogSynchronizer {
            namespace: params.namespace,
            shard: params.shard,
            term: params.term,
            wal: params.wal,
            wal_options: params.wal_options,
            wal_buffer: params.wal_buffer,
            wal_hooks: params.wal_hooks,
            applied: params.applied,
            quorum: params.quorum,
            wal_failure: params.wal_failure,
            commit_offset: params.commit_offset,
            advertised_commit_offset: params.advertised_commit_offset,
            last_appended_offset: params.last_appended_offset,
            state_applier_cond: params.state_applier_cond,
            on_append: params.on_append,
            write_latency: params.write_latency,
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
            pending: RefCell::default(),
            durable_offset: Cell::new(durable_offset),
            started: Cell::new(false),
            broken: Cell::new(false),
            encoded: RefCell::default(),
        });
        let appender = {
            let (ls, requests) = (Rc::clone(&ls), params.requests);
            params.runtime.spawn(async move {
                let result = ls.bg_appender(requests).await;
                ls.push_finish(result);
            })
        };
        let syncer = {
            let (ls, replies) = (Rc::clone(&ls), params.replies);
            params.runtime.spawn(async move {
                let result = ls.bg_syncer(&replies).await;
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

    /// Waits for the end of the stream, then closes it.
    pub(super) async fn sync_and_close(&self) -> Result<(), FollowerError> {
        let result = self.sync().await;
        self.close().await;
        result
    }

    pub(super) fn is_valid(&self) -> bool {
        !self.closed.get()
    }

    /// Closes the stream: it waits for its tasks to end, as Go waits for its
    /// goroutines, and for the entries it appended to be durable, so that the
    /// head of the log covers them. A close while another runs waits for that
    /// one.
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
        let _ = self.make_durable().await;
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

    async fn bg_appender(&self, mut requests: Requests) -> Result<(), FollowerError> {
        loop {
            let message = match unless_canceled(&self.cancel, requests.next()).await {
                None | Some(Err(_)) => return Err(FollowerError::Canceled),
                Some(Ok(None)) => return Ok(()),
                Some(Ok(Some(message))) => message,
            };
            let request =
                AppendView::decode_view(&message).map_err(FollowerError::InvalidMessage)?;
            self.append0(&request).await?;
        }
    }

    async fn append0(&self, req: &AppendView<'_>) -> Result<(), FollowerError> {
        let _timer = self.write_latency.timer();
        self.append(req).await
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
            if entry.offset <= self.durable_offset.get() {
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

        if self.broken.get() {
            return Err(FollowerError::Canceled);
        }

        let entry = LogEntry {
            term: entry.term,
            offset: entry.offset,
            value: entry.value.to_vec(),
            timestamp: entry.timestamp,
            ..LogEntry::default()
        };
        let wal = if self.started.replace(true) {
            self.wal.borrow().clone()
        } else {
            let start = LogStart {
                commit_offset: self.commit_offset.get(),
                next_offset: entry.offset,
                previous_crc: Some(req.previous_entry_crc.unwrap_or_default()),
            };
            let watches = (&self.applied, &self.quorum);
            let started = start_log(
                &self.wal,
                (&self.wal_options, &self.wal_buffer),
                &self.wal_hooks,
                watches,
                start,
            );
            Some(started.await?)
        };
        let wal = wal.ok_or(WalError::Log(fanwal::Error::Closed))?;
        let append = wal.append_entry(&entry, &mut self.encoded.borrow_mut());
        let offset = entry.offset;
        self.pending
            .borrow_mut()
            .push_back(Pending { append, entry });

        self.advertised_commit_offset.set(req.commit_offset);
        self.last_appended_offset.set(offset);

        self.sync_cond.notify_one();
        Ok(())
    }

    async fn bg_syncer(&self, replies: &Replies) -> Result<(), FollowerError> {
        loop {
            if unless_canceled(&self.cancel, self.sync_cond.notified())
                .await
                .is_none()
            {
                return Err(FollowerError::Canceled);
            }
            let old_head_offset = self.durable_offset.get();
            self.make_durable().await?;
            let new_head_offset = self.durable_offset.get();
            if self.wal.borrow().is_some() {
                // The leader committed the entries up to its commit offset:
                // those that are durable here the log never drops
                let committed = self.advertised_commit_offset.get().min(new_head_offset);
                set_committed(&self.quorum, committed);
            }
            self.send_acks(replies, old_head_offset, new_head_offset)
                .await?;
            self.state_applier_cond.notify_one();
        }
    }

    /// Waits for the entries appended to be durable, in their order: the
    /// state applier takes them from then on. If an append failed, as when
    /// the disk is full, or the log put an entry at another offset than the
    /// one it holds, as when one before it failed, it drops that entry and the
    /// ones after it: the stream fails, and the leader sends them again on the
    /// next one.
    async fn make_durable(&self) -> Result<(), FollowerError> {
        while let Some(Pending { append, entry }) = self.pop_pending() {
            match appended_crc(append.await, entry.offset) {
                Ok(crc) => {
                    self.durable_offset.set(entry.offset);
                    self.appended.borrow_mut().add(entry, crc);
                }
                Err(error) => {
                    self.rewind(entry.offset).await?;
                    return Err(error.into());
                }
            }
        }
        Ok(())
    }

    /// Drops the entries from `offset` on, after their append failed, and
    /// stops the stream: it appends no more.
    async fn rewind(&self, offset: i64) -> Result<(), FollowerError> {
        tracing::warn!(
            namespace = self.namespace,
            shard = self.shard,
            offset,
            "Failed to append an entry: dropping the entries after it"
        );
        self.broken.set(true);
        while let Some(Pending { append, .. }) = self.pop_pending() {
            let _ = append.await;
        }
        self.last_appended_offset.set(offset - 1);
        let wal = self.wal.borrow().clone();
        if let Some(wal) = wal
            && self.wal_failure.check().is_ok()
            && wal.head_offset() > offset
        {
            wal.truncate_after(offset - 1).await?;
        }
        Ok(())
    }

    fn pop_pending(&self) -> Option<Pending> {
        self.pending.borrow_mut().pop_front()
    }

    async fn send_acks(
        &self,
        replies: &Replies,
        old_head_offset: i64,
        new_head_offset: i64,
    ) -> Result<(), FollowerError> {
        let re_acks = mem::take(&mut *self.re_ack_offsets.borrow_mut());

        if self.cumulative_acks.get() {
            if re_acks.is_empty() && new_head_offset <= old_head_offset {
                return Ok(());
            }
            return self.send_ack(replies, new_head_offset).await;
        }

        for offset in re_acks {
            self.send_ack(replies, offset).await?;
        }
        for offset in old_head_offset + 1..=new_head_offset {
            self.send_ack(replies, offset).await?;
        }
        Ok(())
    }

    async fn send_ack(&self, replies: &Replies, offset: i64) -> Result<(), FollowerError> {
        let ack = Ack {
            offset,
            ..Ack::default()
        };
        match unless_canceled(&self.cancel, replies.send(ack.encode_to_vec())).await {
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
#[path = "../../test/controller/follow/log_synchronizer.rs"]
mod tests;
