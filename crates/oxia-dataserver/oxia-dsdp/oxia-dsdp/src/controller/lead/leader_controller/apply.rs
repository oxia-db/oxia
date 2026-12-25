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

//! The proposals, and the task that applies the committed entries.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Poll, Waker};

use buffa::Message;
use fanwal::Append;
use oxia_backoff::backoff::new_back_off;
use oxia_proto::io::oxia::proto::v1::WriteResponse;
use oxia_proto::replication::{LogEntry, LogEntryView};
use oxia_rt::{Instant, Runtime};
use roble::Fs;
use tokio::sync::{Notify, oneshot};

use super::leader_controller::Metrics;
use crate::controller::lead::WrapperUpdateCallback;
use crate::controller::lead::quorum_ack_tracker::{ProgressWaiter, QuorumAckTracker};
use crate::error::LeaderError;
use crate::error::{StateMachineError, WalError};
use crate::sm::proposal::{ApplyResponse, Proposal as LogProposal};
use crate::wal::{ShardLog, set_applied, set_committed};
use fanwal::Cursor as LogCursor;
use fanwal::{CommitWatch, Log};
use oxia_db::{Db, DbError};

pub(super) type Answer = oneshot::Sender<Result<WriteResponse, LeaderError>>;

#[derive(Debug)]
pub(super) struct Proposal {
    /// The offset of its entry, which the applier reads from the log.
    pub(super) offset: i64,
    /// When the entry was proposed, which its write latency runs from.
    pub(super) proposed_at: Instant,
    pub(super) answer: Option<Answer>,
}

/// A proposal appended to the log, and not durable yet.
pub(super) struct Appended {
    /// Resolves once the entry is durable.
    pub(super) append: Append,
    pub(super) proposal: Proposal,
}

impl fmt::Debug for Appended {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Appended")
            .field("offset", &self.proposal.offset)
            .finish_non_exhaustive()
    }
}

/// The proposals of a term: those appended, which the task that makes them
/// durable takes in their order, then those durable, which the applier takes.
#[derive(Debug, Default)]
pub(super) struct Proposals {
    queue: RefCell<VecDeque<Proposal>>,
    waker: RefCell<Option<Waker>>,
    closed: Cell<bool>,
    appended: RefCell<VecDeque<Appended>>,
    /// Notifies the task that makes the proposals durable of an append, or of
    /// the close.
    appending: Notify,
    /// Whether the log drops the entries after a failed append: no proposal
    /// is appended meanwhile.
    rewinding: Cell<bool>,
    /// The number of times it did.
    rewinds: Cell<u64>,
    /// Notifies the waits for the proposals to be durable.
    progress: Notify,
    /// Whether the task that makes the proposals durable ended.
    durable_ended: Cell<bool>,
}

impl Proposals {
    /// Queues a proposal appended to the log, for the task that waits for it
    /// to be durable.
    pub(super) fn append(&self, appended: Appended) {
        self.appended.borrow_mut().push_back(appended);
        self.appending.notify_one();
    }

    /// Queues a durable proposal, for the applier.
    pub(super) fn push(&self, proposal: Proposal) {
        self.queue.borrow_mut().push_back(proposal);
        self.wake();
    }

    pub(super) fn close(&self) {
        self.closed.set(true);
        self.wake();
        self.appending.notify_one();
        self.progress.notify_waiters();
    }

    pub(super) fn is_closed(&self) -> bool {
        self.closed.get()
    }

    /// The next proposal appended, waiting for one; none once the proposals
    /// are closed and every one appended was taken.
    pub(super) async fn next_appended(&self) -> Option<Appended> {
        loop {
            if let Some(appended) = self.pop_appended() {
                return Some(appended);
            }
            if self.closed.get() {
                return None;
            }
            self.appending.notified().await;
        }
    }

    /// The next proposal appended, if any.
    pub(super) fn pop_appended(&self) -> Option<Appended> {
        self.appended.borrow_mut().pop_front()
    }

    pub(super) fn is_rewinding(&self) -> bool {
        self.rewinding.get()
    }

    pub(super) fn set_rewinding(&self, rewinding: bool) {
        self.rewinding.set(rewinding);
        if !rewinding {
            self.rewinds.set(self.rewinds.get() + 1);
        }
    }

    pub(super) fn rewinds(&self) -> u64 {
        self.rewinds.get()
    }

    /// What notifies the waits for the proposals to be durable.
    pub(super) fn progress(&self) -> &Notify {
        &self.progress
    }

    pub(super) fn notify_progress(&self) {
        self.progress.notify_waiters();
    }

    fn wake(&self) {
        if let Some(waker) = self.waker.borrow_mut().take() {
            waker.wake();
        }
    }

    async fn closed(&self) {
        poll_fn(|cx| {
            if self.closed.get() {
                return Poll::Ready(());
            }
            *self.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }

    async fn next(&self) -> Option<Proposal> {
        poll_fn(|cx| {
            if let Some(proposal) = self.queue.borrow_mut().pop_front() {
                return Poll::Ready(Some(proposal));
            }
            // The proposals that the task that makes them durable still holds
            // come after the close
            if self.closed.get() && self.durable_ended.get() {
                return Poll::Ready(None);
            }
            *self.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    /// The task that makes the proposals durable ended: it queued its last.
    pub(super) fn end_durable(&self) {
        self.durable_ended.set(true);
        self.wake();
    }
}

pub(super) struct Applying<F: Fs> {
    pub(super) namespace: String,
    pub(super) shard: i64,
    pub(super) term: i64,
    pub(super) runtime: Runtime,
    pub(super) wal: Log,
    pub(super) applied: CommitWatch,
    pub(super) quorum: CommitWatch,
    pub(super) db: Rc<Db<F>>,
    pub(super) proposals: Rc<Proposals>,
    pub(super) tracker: Rc<QuorumAckTracker>,
    pub(super) waiter: ProgressWaiter,
    pub(super) applied_offset: Rc<Cell<i64>>,
    pub(super) metrics: Rc<Metrics>,
    /// The cursor that reads the entries to apply, at the next one.
    pub(super) cursor: Option<LogCursor>,
}

/// Applies the committed entries of the term, one at a time and in the order
/// of their offsets, as Go's `applyCommitted`. A failure that doesn't reject
/// the request, like a storage error, is retried until the entry is applied:
/// moving on would apply the next entries without it. Once the term ends, the
/// entries left fail, and the next leader applies them from the log.
pub(super) async fn apply_committed<F: Fs>(mut applying: Applying<F>) {
    let mut callback = WrapperUpdateCallback::default();
    let mut ended = false;
    while let Some(proposal) = applying.proposals.next().await {
        let offset = proposal.offset;
        let result = if ended
            || applying
                .waiter
                .wait_for_commit_offset(offset)
                .await
                .is_err()
        {
            ended = true;
            Err(LeaderError::NotApplied { offset })
        } else {
            // The entry is committed, and durable here: the log never drops it
            set_committed(&applying.quorum, applying.tracker.commit_offset());
            let read = applying.read(offset).await;
            let crc = read.as_ref().map_or(0, |(_, crc)| *crc);
            let mut result = async { apply(&applying.db, &read?.0, &mut callback).await }.await;
            if !is_applied(&result) {
                result = applying.retry_apply(offset, result, &mut callback).await;
            }
            if is_applied(&result) {
                applying.applied_offset.set(offset);
                set_applied(&applying.applied, &applying.quorum, offset);
                if let Ok(ApplyResponse {
                    checksum: Some(checksum),
                    ..
                }) = result
                {
                    applying.metrics.record_checksums(checksum, crc);
                }
            } else {
                ended = true;
            }
            result.map(|response| response.write_response)
        };
        if ended {
            applying.proposals.close();
        }
        let latency = applying.runtime.now() - proposal.proposed_at;
        applying.metrics.write_latency.record(latency);
        if let Some(answer) = proposal.answer {
            let _ = answer.send(result);
        }
    }
}

/// Whether the apply of an entry that returned `result` is complete, as Go's
/// `isApplied`: a rejected request has no effect, but its entry is applied.
pub(super) fn is_applied(result: &Result<ApplyResponse, LeaderError>) -> bool {
    matches!(
        result,
        Ok(_) | Err(LeaderError::Db(DbError::WriteRejected(_)))
    )
}

impl<F: Fs> Applying<F> {
    /// The committed entry at `offset`, the next one to apply, and the CRC of its
    /// record, through the applier's cursor.
    async fn read(&mut self, offset: i64) -> Result<(LogEntry, u32), LeaderError> {
        let position = u64::try_from(offset).unwrap_or(0);
        let cursor = match &mut self.cursor {
            Some(cursor) if cursor.offset() == position => cursor,
            cursor => cursor.insert(self.wal.cursor(position).map_err(WalError::from)?),
        };
        let read = cursor.next().await;
        let read = read.map_err(WalError::from)?;
        let read = read.ok_or(WalError::Log(fanwal::Error::Closed))?;
        let entry = LogEntry::decode_from_slice(&read).map_err(StateMachineError::InvalidEntry)?;
        Ok((entry, read.meta().checksum.unwrap_or_default()))
    }

    /// Applies again the entry at `offset`, which failed to apply with
    /// `result`, until it's applied or rejected, or the term ends, as Go's
    /// `retryApply`.
    async fn retry_apply(
        &self,
        offset: i64,
        mut result: Result<ApplyResponse, LeaderError>,
        callback: &mut WrapperUpdateCallback,
    ) -> Result<ApplyResponse, LeaderError> {
        let mut backoff = new_back_off(&self.runtime);
        while let Err(error) = &result
            && !is_applied(&result)
        {
            if self.proposals.closed.get() {
                return Err(LeaderError::NotApplied { offset });
            }
            let retry_after = backoff.next().unwrap_or_default();
            tracing::error!(
                namespace = self.namespace,
                shard = self.shard,
                term = self.term,
                offset,
                %error,
                ?retry_after,
                "Failed to apply a committed entry, retrying"
            );
            let mut sleep = pin!(self.runtime.sleep(retry_after));
            let mut closed = pin!(self.proposals.closed());
            let slept = poll_fn(|cx| {
                if sleep.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(true);
                }
                closed.as_mut().poll(cx).map(|()| false)
            })
            .await;
            if slept {
                // The failed apply can have modified the request, like the key
                // of a sequential put: apply the entry as it was appended to
                // the log
                result = self.apply_from_wal(offset, callback).await;
            }
        }
        result
    }

    /// Applies the entry at `offset`, as the log has it, as Go's
    /// `applyFromWal`.
    async fn apply_from_wal(
        &self,
        offset: i64,
        callback: &mut WrapperUpdateCallback,
    ) -> Result<ApplyResponse, LeaderError> {
        let entry = self.wal.read(offset).await?;
        let entry = LogEntry::decode_from_slice(&entry).map_err(StateMachineError::InvalidEntry)?;
        apply(&self.db, &entry, callback).await
    }
}

/// Applies `entry` as the proposal that it holds: a rejected write is a
/// database error, as the clients get it.
pub(super) async fn apply<F: Fs>(
    db: &Db<F>,
    entry: &LogEntry,
    callback: &mut WrapperUpdateCallback,
) -> Result<ApplyResponse, LeaderError> {
    let entry = LogEntryView {
        term: entry.term,
        offset: entry.offset,
        value: &entry.value,
        timestamp: entry.timestamp,
        ..LogEntryView::default()
    };
    let proposal = LogProposal::from_log_entry(&entry)?;
    Ok(proposal.apply(db, callback).await?)
}
