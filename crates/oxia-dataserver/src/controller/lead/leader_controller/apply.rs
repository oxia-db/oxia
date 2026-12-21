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
use std::future::poll_fn;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use compio_sim_buggify::buggify;

use buffa::Message;
use oxia_common::time::backoff::new_back_off;
use oxia_proto::io::oxia::proto::v1::WriteResponse;
use oxia_proto::replication::LogEntry;
use oxia_runtime::{Instant, Runtime};
use roble::Fs;
use tokio::sync::{Notify, oneshot};

use super::error::LeaderError;
use super::leader_controller::{HOLD_APPLY, Metrics};
use crate::controller::lead::WrapperUpdateCallback;
use crate::controller::lead::quorum_ack_tracker::ProgressWaiter;
use crate::controller::statemachine::StateMachineError;
use crate::controller::statemachine::proposal::{ApplyResponse, Proposal as LogProposal};
use crate::db::{Db, DbError};
use crate::wal::Wal;

pub(super) type Answer = oneshot::Sender<Result<WriteResponse, LeaderError>>;

#[derive(Debug)]
pub(super) struct Proposal {
    pub(super) entry: LogEntry,
    /// The CRC of the record of the entry in the log.
    pub(super) crc: u32,
    /// When the entry was proposed, which its write latency runs from.
    pub(super) proposed_at: Instant,
    pub(super) answer: Option<Answer>,
}

#[derive(Debug, Default)]
pub(super) struct Proposals {
    queue: RefCell<VecDeque<Proposal>>,
    waker: RefCell<Option<Waker>>,
    closed: Cell<bool>,
    /// Notifies the task that syncs the log of a proposal, or of the close.
    appended: Notify,
}

impl Proposals {
    pub(super) fn push(&self, proposal: Proposal) {
        self.queue.borrow_mut().push_back(proposal);
        self.wake();
        self.appended.notify_one();
    }

    pub(super) fn close(&self) {
        self.closed.set(true);
        self.wake();
        self.appended.notify_one();
    }

    /// Waits for a proposal pushed since the last wait, and returns `false`
    /// once the proposals are closed.
    pub(super) async fn appended(&self) -> bool {
        self.appended.notified().await;
        !self.closed.get()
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
            if self.closed.get() {
                return Poll::Ready(None);
            }
            *self.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }
}

pub(super) struct Applying<F: Fs> {
    pub(super) namespace: String,
    pub(super) shard: i64,
    pub(super) term: i64,
    pub(super) runtime: Runtime,
    pub(super) wal: Rc<Wal<F>>,
    pub(super) db: Rc<Db<F>>,
    pub(super) proposals: Rc<Proposals>,
    pub(super) waiter: ProgressWaiter,
    pub(super) applied_offset: Rc<Cell<i64>>,
    pub(super) metrics: Rc<Metrics>,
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
        let offset = proposal.entry.offset;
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
            if buggify!(name = HOLD_APPLY, p = 0.0) {
                let hold = compio_sim_buggify::value::<Duration>(HOLD_APPLY);
                applying.runtime.sleep(hold.unwrap_or_default()).await;
            }
            let mut result = apply(&applying.db, &proposal.entry, &mut callback).await;
            if !is_applied(&result) {
                result = applying.retry_apply(offset, result, &mut callback).await;
            }
            if is_applied(&result) {
                applying.applied_offset.set(offset);
                if let Ok(ApplyResponse {
                    checksum: Some(checksum),
                    ..
                }) = result
                {
                    applying.metrics.record_checksums(checksum, proposal.crc);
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
        let mut reader = self.wal.reader(offset - 1)?;
        let mut buf = Vec::new();
        let record = reader.read_next(&mut buf).await?;
        let entry =
            LogEntry::decode(&mut &record.payload[..]).map_err(StateMachineError::InvalidEntry)?;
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
    let proposal = LogProposal::from_log_entry(entry)?;
    Ok(proposal.apply(db, callback).await?)
}
