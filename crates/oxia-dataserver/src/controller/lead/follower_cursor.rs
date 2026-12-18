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

//! The cursor of a follower on the leader's log, from `follower_cursor.go`.
//!
//! Not ported yet: the cursors of the observers, such as the children of a
//! split, and the snapshots: a follower that needs one fails the cursor's
//! attempts, with [`CursorError::SnapshotNotSupported`], until they come.

use std::cell::{Cell, RefCell};
use std::convert::Infallible;
use std::future::poll_fn;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use buffa::Message;
use oxia_common::constant::ProtocolError;
use oxia_common::rpc::grpc::{Code, Status};
use oxia_common::time::backoff::BackOff;
use oxia_proto::replication::{Append, LogEntry};
use oxia_runtime::{JoinHandle, Runtime};
use roble::Fs;
use tokio::sync::oneshot;

use super::quorum_ack_tracker::{CursorAcker, ProgressWaiter, QuorumAckError, QuorumAckTracker};
use crate::rpc::rpc_provider::{ReplicateClient, ReplicateStreamProvider};
use crate::wal::{INVALID_OFFSET, Reader, Wal, WalError};

/// The cursor of a follower on the leader's log, as Go's `FollowerCursor`: it
/// sends the entries of the log to the follower, from the last one that the
/// follower holds, and acknowledges to the leader's tracker the ones that the
/// follower acknowledges.
///
/// Its task runs on the leader's core until the cursor is closed, and
/// retries, with a backoff, the streams that fail.
#[derive(Debug)]
pub struct FollowerCursor {
    shard: i64,
    offsets: Rc<Offsets>,
    /// Closes the task once dropped.
    close: oneshot::Sender<Infallible>,
    run: JoinHandle<()>,
}

#[derive(Debug)]
struct Offsets {
    last_pushed: Cell<i64>,
    ack_offset: Cell<i64>,
}

impl FollowerCursor {
    /// Starts the cursor of `follower`, which holds the entries up to
    /// `ack_offset`, for `shard` of `namespace` in `term`, as Go's
    /// `NewFollowerCursor`: it streams the entries of `wal` through
    /// `provider`, and acknowledges them to `tracker`. With
    /// `advertise_commit`, it also sends the advances of the commit offset
    /// once the follower has every entry, as the term pins
    /// `FEATURE_COMMIT_ADVERTISEMENT`.
    ///
    /// # Errors
    ///
    /// Those of [`QuorumAckTracker::new_cursor_acker`]: the tracker has a
    /// cursor for each follower already, or `ack_offset` is past its head.
    #[allow(clippy::too_many_arguments)]
    pub fn new<F: Fs + 'static, R: ReplicateStreamProvider + 'static>(
        runtime: &Runtime,
        follower: &str,
        term: i64,
        namespace: &str,
        shard: i64,
        provider: Rc<R>,
        tracker: &Rc<QuorumAckTracker>,
        wal: Rc<Wal<F>>,
        ack_offset: i64,
        advertise_commit: bool,
    ) -> Result<Self, QuorumAckError> {
        let acker = tracker.new_cursor_acker(ack_offset)?;
        let offsets = Rc::new(Offsets {
            last_pushed: Cell::new(ack_offset),
            ack_offset: Cell::new(ack_offset),
        });
        let cursor = Cursor {
            runtime: runtime.clone(),
            term,
            follower: follower.to_owned(),
            namespace: namespace.to_owned(),
            shard,
            provider,
            tracker: Rc::clone(tracker),
            acker: RefCell::new(acker),
            wal,
            offsets: Rc::clone(&offsets),
            advertise_commit,
            back_off: RefCell::new(BackOff::new(runtime.clone())),
        };
        let (close, closed) = oneshot::channel();
        let run = runtime.spawn(async move {
            let mut closed = pin!(closed);
            let mut run = pin!(cursor.run());
            poll_fn(|cx| {
                if closed.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(());
                }
                run.as_mut().poll(cx)
            })
            .await;
        });
        Ok(FollowerCursor {
            shard,
            offsets,
            close,
            run,
        })
    }

    /// Stops the cursor, as Go's `Close`, and waits for its task to end: the
    /// stream to the follower is cancelled.
    pub async fn close(self) {
        let FollowerCursor { close, run, .. } = self;
        drop(close);
        run.await;
    }

    /// The shard of the cursor, as Go's `ShardId`.
    pub fn shard_id(&self) -> i64 {
        self.shard
    }

    /// The offset of the last entry sent to the follower, as Go's
    /// `LastPushed`.
    pub fn last_pushed(&self) -> i64 {
        self.offsets.last_pushed.get()
    }

    /// The offset of the last entry that the follower acknowledged, as Go's
    /// `AckOffset`.
    pub fn ack_offset(&self) -> i64 {
        self.offsets.ack_offset.get()
    }
}

struct Cursor<F: Fs, R> {
    runtime: Runtime,
    term: i64,
    follower: String,
    namespace: String,
    shard: i64,
    provider: Rc<R>,
    tracker: Rc<QuorumAckTracker>,
    acker: RefCell<CursorAcker>,
    wal: Rc<Wal<F>>,
    offsets: Rc<Offsets>,
    advertise_commit: bool,
    back_off: RefCell<BackOff>,
}

impl<F: Fs + 'static, R: ReplicateStreamProvider> Cursor<F, R> {
    async fn run(&self) {
        loop {
            let error = match self.run_once().await {
                Ok(()) | Err(CursorError::Tracker(QuorumAckError::Closed)) => return,
                Err(error) => error,
            };
            if error.is_not_member() {
                tracing::warn!(
                    namespace = self.namespace,
                    shard = self.shard,
                    term = self.term,
                    follower = self.follower,
                    "Follower reported not-member status, resetting ack offset to trigger snapshot"
                );
                self.offsets.ack_offset.set(INVALID_OFFSET);
                self.offsets.last_pushed.set(INVALID_OFFSET);
            }
            let retry_after = self.back_off.borrow_mut().next_back_off();
            tracing::warn!(
                namespace = self.namespace,
                shard = self.shard,
                term = self.term,
                follower = self.follower,
                %error,
                ?retry_after,
                "Error while pushing entries to follower"
            );
            self.runtime.sleep(retry_after).await;
        }
    }

    async fn run_once(&self) -> Result<(), CursorError> {
        if self.should_send_snapshot() {
            return Err(CursorError::SnapshotNotSupported);
        }
        self.stream_entries().await
    }

    fn should_send_snapshot(&self) -> bool {
        let ack_offset = self.offsets.ack_offset.get();
        let wal_first_offset = self.wal.first_offset();
        let commit_offset = self.tracker.commit_offset();
        if ack_offset == INVALID_OFFSET && commit_offset >= 0 {
            if wal_first_offset == 0 {
                return false;
            }
            tracing::info!(
                namespace = self.namespace,
                shard = self.shard,
                term = self.term,
                follower = self.follower,
                follower_ack_offset = ack_offset,
                leader_commit_offset = commit_offset,
                "Sending snapshot to empty follower"
            );
            true
        } else if wal_first_offset > 0 && ack_offset + 1 < wal_first_offset {
            tracing::info!(
                namespace = self.namespace,
                shard = self.shard,
                term = self.term,
                follower = self.follower,
                follower_ack_offset = ack_offset,
                wal_first_offset,
                wal_last_offset = self.wal.last_offset(),
                "The follower is behind the first available entry in the leader WAL"
            );
            true
        } else {
            false
        }
    }

    async fn stream_entries(&self) -> Result<(), CursorError> {
        let stream = self
            .provider
            .get_replicate_stream(&self.follower, &self.namespace, self.shard, self.term, &[])
            .await?;
        let current_offset = self.offsets.ack_offset.get();
        let mut reader = self.wal.reader(current_offset)?;
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term = self.term,
            follower = self.follower,
            ack_offset = current_offset,
            "Successfully attached cursor follower"
        );
        let mut send = pin!(self.stream_entries_loop(&stream, &mut reader, current_offset));
        let mut recv = pin!(self.receive_acks(&stream));
        let mut acks_ended = false;
        poll_fn(|cx| {
            if !acks_ended && let Poll::Ready(result) = recv.as_mut().poll(cx) {
                result?;
                acks_ended = true;
            }
            send.as_mut().poll(cx)
        })
        .await
    }

    async fn stream_entries_loop(
        &self,
        stream: &R::Replicate,
        reader: &mut Reader<'_, F>,
        mut current_offset: i64,
    ) -> Result<(), CursorError> {
        let mut waiter = self.tracker.waiter();
        let mut last_sent_commit_offset = INVALID_OFFSET;
        let mut buf = Vec::new();
        loop {
            if !reader.has_next() {
                last_sent_commit_offset = self
                    .wait_at_head(
                        stream,
                        reader,
                        &mut waiter,
                        current_offset,
                        last_sent_commit_offset,
                    )
                    .await?;
                continue;
            }
            let record = reader.read_next(&mut buf).await?;
            let previous_crc = record.previous_crc;
            let entry = LogEntry::decode_from_slice(record.payload)?;
            let offset = entry.offset;
            tracing::debug!(
                namespace = self.namespace,
                shard = self.shard,
                follower = self.follower,
                offset,
                "Sending entries to follower"
            );
            let commit_offset = self.tracker.commit_offset();
            stream
                .send(&Append {
                    term: self.term,
                    entry: entry.into(),
                    commit_offset,
                    previous_entry_crc: Some(previous_crc),
                    cumulative_acks_supported: true,
                    ..Append::default()
                })
                .await?;
            self.offsets.last_pushed.set(offset);
            current_offset = offset;
            last_sent_commit_offset = commit_offset;
        }
    }

    async fn wait_at_head(
        &self,
        stream: &R::Replicate,
        reader: &Reader<'_, F>,
        waiter: &mut ProgressWaiter,
        current_offset: i64,
        last_sent_commit_offset: i64,
    ) -> Result<i64, CursorError> {
        if !self.advertise_commit {
            waiter.wait_for_head_offset(current_offset + 1).await?;
            return Ok(last_sent_commit_offset);
        }
        waiter
            .wait_for_head_offset_or_commit_advance(current_offset + 1, last_sent_commit_offset)
            .await?;
        let commit_offset = self.tracker.commit_offset();
        if commit_offset <= last_sent_commit_offset || reader.has_next() {
            return Ok(last_sent_commit_offset);
        }
        stream
            .send(&Append {
                term: self.term,
                commit_offset,
                cumulative_acks_supported: true,
                ..Append::default()
            })
            .await?;
        Ok(commit_offset)
    }

    async fn receive_acks(&self, stream: &R::Replicate) -> Result<(), CursorError> {
        loop {
            let ack = match stream.recv().await {
                Ok(Some(ack)) => ack,
                Ok(None) => {
                    tracing::info!(
                        namespace = self.namespace,
                        shard = self.shard,
                        term = self.term,
                        follower = self.follower,
                        "Ack stream finished"
                    );
                    return Ok(());
                }
                Err(status) => {
                    if !matches!(status.code(), Code::Canceled | Code::Unavailable) {
                        tracing::warn!(
                            namespace = self.namespace,
                            shard = self.shard,
                            term = self.term,
                            follower = self.follower,
                            error = %status,
                            "Error while receiving acks"
                        );
                    }
                    return Err(status.into());
                }
            };
            tracing::debug!(
                namespace = self.namespace,
                shard = self.shard,
                follower = self.follower,
                offset = ack.offset,
                "Received ack"
            );
            self.acker.borrow_mut().ack(ack.offset);
            self.offsets.ack_offset.set(ack.offset);
            self.back_off.borrow_mut().reset();
        }
    }
}

/// Why an attempt of a cursor fails: the cursor retries it.
#[derive(Debug, thiserror::Error)]
pub enum CursorError {
    /// A call to the follower failed.
    #[error("{0}")]
    Rpc(#[from] Status),
    /// The log failed.
    #[error("{0}")]
    Wal(#[from] WalError),
    /// An entry of the log doesn't decode.
    #[error("invalid log entry: {0}")]
    InvalidEntry(#[from] buffa::DecodeError),
    /// The tracker closed: the term ended.
    #[error("{0}")]
    Tracker(#[from] QuorumAckError),
    /// The follower needs a snapshot, which is not ported yet.
    #[error("sending a snapshot to a follower is not supported yet")]
    SnapshotNotSupported,
}

impl CursorError {
    fn is_not_member(&self) -> bool {
        matches!(self, CursorError::Rpc(status)
            if ProtocolError::from_status(status) == Some(ProtocolError::NodeIsNotMember))
    }
}

#[cfg(test)]
pub(crate) mod tests;
