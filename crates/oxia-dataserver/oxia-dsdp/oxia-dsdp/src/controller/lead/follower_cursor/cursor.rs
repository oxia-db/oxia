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

//! The task of a cursor, which sends the follower a snapshot, then streams the entries of the log
//! and receives the acknowledgments.

use std::cell::{Cell, RefCell};
use std::future::poll_fn;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use backon::ExponentialBackoff;
use buffa::Message;
use fanwal::Cursor as LogCursor;
use oxia_backoff::backoff::new_back_off;
use oxia_error::Code;
use oxia_proto::replication::{Append, LogEntry, SnapshotChunk};
use oxia_rt::Runtime;
use roble::Fs;

use super::follower_cursor::{Offsets, Role, SnapshotMetrics};
use crate::controller::lead::quorum_ack_tracker::{CursorAcker, QuorumAckTracker};
use crate::error::WalError;
use crate::error::{CursorError, QuorumAckError};
use crate::rpc::rpc_provider::{ReplicateClient, ReplicateStreamProvider, SendSnapshotClient};
use crate::wal::INVALID_OFFSET;
use fanwal::Log;
use oxia_db::Db;
use oxia_db::kvstore::Snapshot;

pub(super) struct Cursor<F: Fs, R> {
    pub(super) runtime: Runtime,
    pub(super) term: i64,
    pub(super) follower: String,
    pub(super) namespace: String,
    pub(super) shard: i64,
    pub(super) provider: Rc<R>,
    pub(super) tracker: Rc<QuorumAckTracker>,
    pub(super) acker: RefCell<CursorAcker>,
    pub(super) wal: Log,
    pub(super) db: Rc<Db<F>>,
    pub(super) offsets: Rc<Offsets>,
    pub(super) role: Role,
    pub(super) back_off: RefCell<ExponentialBackoff>,
    pub(super) closing: Cell<bool>,
    pub(super) sending_snapshot: Cell<bool>,
    pub(super) snapshot_metrics: SnapshotMetrics,
}

impl<F: Fs + 'static, R: ReplicateStreamProvider> Cursor<F, R> {
    pub(super) async fn run(&self) {
        loop {
            let error = match self.run_once().await {
                Ok(()) | Err(CursorError::Tracker(QuorumAckError::Closed)) => return,
                Err(_) if self.closing.get() => return,
                Err(error) => error,
            };
            // The log trimmed the entries that the follower needs: the next
            // run sends a snapshot at once
            if matches!(
                error,
                CursorError::Wal(WalError::Log(fanwal::Error::Trimmed { .. }))
            ) {
                continue;
            }
            if error.is_not_member() {
                tracing::warn!(
                    namespace = self.namespace,
                    shard = self.shard,
                    term = self.term,
                    follower = self.follower,
                    "Follower reported not-member status, resetting ack offset to trigger snapshot"
                );
                self.offsets.set_ack_offset(INVALID_OFFSET);
                self.offsets.last_pushed.set(INVALID_OFFSET);
            }
            let retry_after = self.back_off.borrow_mut().next().unwrap_or_default();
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

    /// Sends a snapshot if the follower needs one, as the log trimmed the
    /// entry after its ack, then streams the entries from there.
    async fn run_once(&self) -> Result<(), CursorError> {
        // A member of a split child starts from a snapshot of the parent that
        // holds an entry: installing it records the split filter, and the
        // member's log starts after that entry
        let seeding = self.role.observer && self.offsets.ack_offset.get() == INVALID_OFFSET;
        if seeding {
            self.tracker
                .waiter()
                .wait_for_head_offset_or_commit_advance(i64::MAX, INVALID_OFFSET)
                .await?;
        }
        let reader = if seeding { None } else { self.open_reader()? };
        let reader = match reader {
            Some(reader) => reader,
            None => {
                let timer = self.snapshot_metrics.transfer_time.timer();
                if let Err(error) = self.send_snapshot().await {
                    timer.discard();
                    self.snapshot_metrics.failed.inc();
                    return Err(error);
                }
                timer.stop();
                if seeding && self.offsets.ack_offset.get() == INVALID_OFFSET {
                    return Err(CursorError::SnapshotWithoutEntry);
                }
                // The log may have trimmed past the snapshot meanwhile: the
                // next run sends another
                self.open_cursor()?
            }
        };
        self.stream_entries(reader).await
    }

    /// A cursor of the log at the entry after the follower's ack, or none if
    /// the log trimmed it: the follower needs a snapshot.
    fn open_reader(&self) -> Result<Option<LogCursor>, CursorError> {
        match self.open_cursor() {
            Ok(reader) => Ok(Some(reader)),
            Err(CursorError::Wal(WalError::Log(fanwal::Error::Trimmed { first }))) => {
                tracing::info!(
                    namespace = self.namespace,
                    shard = self.shard,
                    term = self.term,
                    follower = self.follower,
                    follower_ack_offset = self.offsets.ack_offset.get(),
                    leader_commit_offset = self.tracker.commit_offset(),
                    wal_first_offset = first,
                    "The follower is behind the first entry of the leader's log, sending a snapshot"
                );
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// A cursor of the log at the entry after the follower's ack.
    fn open_cursor(&self) -> Result<LogCursor, CursorError> {
        let first = u64::try_from(self.offsets.ack_offset.get() + 1).unwrap_or(0);
        Ok(self.wal.cursor(first).map_err(WalError::from)?)
    }

    async fn send_snapshot(&self) -> Result<(), CursorError> {
        self.snapshot_metrics.started.inc();
        let stream = self
            .provider
            .send_snapshot(
                &self.follower,
                &self.namespace,
                self.shard,
                self.term,
                &self.role.split_metadata,
            )
            .await?;
        self.sending_snapshot.set(true);
        let result = match self.db.snapshot().await {
            Ok(mut snapshot) => {
                let sent = {
                    let mut send = pin!(self.send_snapshot_chunks(stream, &mut snapshot));
                    poll_fn(|cx| {
                        if self.closing.get() {
                            return Poll::Ready(Err(CursorError::Closed));
                        }
                        send.as_mut().poll(cx)
                    })
                    .await
                };
                let closed = snapshot.close().await;
                sent.and(closed.map_err(CursorError::from))
            }
            Err(error) => Err(error.into()),
        };
        self.sending_snapshot.set(false);
        result
    }

    async fn send_snapshot_chunks(
        &self,
        stream: R::Snapshot,
        snapshot: &mut Snapshot<F>,
    ) -> Result<(), CursorError> {
        let mut chunks_count = 0u64;
        let mut total_size = 0u64;
        let start = self.runtime.now();
        while snapshot.valid() {
            let chunk = snapshot.chunk().await?;
            tracing::debug!(
                namespace = self.namespace,
                shard = self.shard,
                follower = self.follower,
                chunk_name = chunk.name(),
                chunk_size = chunk.content().len(),
                "Sending snapshot chunk"
            );
            let size = chunk.content().len() as u64;
            stream
                .send(&SnapshotChunk {
                    term: self.term,
                    name: chunk.name().to_owned().into(),
                    chunk_index: chunk.index(),
                    chunk_count: chunk.total_count(),
                    content: chunk.into_content(),
                    ..SnapshotChunk::default()
                })
                .await?;
            chunks_count += 1;
            total_size += size;
            self.snapshot_metrics.bytes_sent.add(size);
            snapshot.next();
        }
        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            follower = self.follower,
            "Sent the complete snapshot, waiting for response"
        );
        let response = stream.close_and_recv().await?;
        let elapsed = self.runtime.now() - start;
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term = self.term,
            follower = self.follower,
            chunks_count,
            total_size,
            ?elapsed,
            throughput = format!("{:.0} B/s", total_size as f64 / elapsed.as_secs_f64()),
            follower_ack_offset = response.ack_offset,
            "Successfully sent snapshot to follower"
        );
        self.offsets.set_ack_offset(response.ack_offset);
        self.snapshot_metrics.completed.inc();
        Ok(())
    }

    async fn stream_entries(&self, mut reader: LogCursor) -> Result<(), CursorError> {
        let stream = self
            .provider
            .get_replicate_stream(
                &self.follower,
                &self.namespace,
                self.shard,
                self.term,
                &self.role.split_metadata,
            )
            .await?;
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term = self.term,
            follower = self.follower,
            ack_offset = self.offsets.ack_offset.get(),
            "Successfully attached cursor follower"
        );
        let mut send = pin!(self.stream_entries_loop(&stream, &mut reader));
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

    /// Sends the entries that `reader` reads, which waits at the head of the
    /// log: Go's reader reads the synced entries. At the head, a follower
    /// that takes the commit offset on its own gets it as it advances. It
    /// ends once the term does. An entry that the leader drops after a failed
    /// append holds another offset than its position, which the follower
    /// refuses.
    async fn stream_entries_loop(
        &self,
        stream: &R::Replicate,
        reader: &mut LogCursor,
    ) -> Result<(), CursorError> {
        let mut waiter = self.tracker.waiter();
        let advertises = self.role.observer || self.role.advertise_commit;
        let mut last_sent_commit_offset = INVALID_OFFSET;
        loop {
            let watched = if advertises {
                last_sent_commit_offset
            } else {
                i64::MAX
            };
            let read = {
                let mut next = pin!(reader.next());
                let mut waited =
                    pin!(waiter.wait_for_head_offset_or_commit_advance(i64::MAX, watched));
                poll_fn(|cx| {
                    if let Poll::Ready(read) = next.as_mut().poll(cx) {
                        return Poll::Ready(Ok(Some(read)));
                    }
                    waited.as_mut().poll(cx).map(|waited| waited.map(|()| None))
                })
                .await?
            };
            let Some(read) = read else {
                let commit_offset = self.tracker.commit_offset();
                stream
                    .send(&Append {
                        term: self.term,
                        commit_offset,
                        cumulative_acks_supported: true,
                        ..Append::default()
                    })
                    .await?;
                last_sent_commit_offset = commit_offset;
                continue;
            };
            let read = read.map_err(WalError::from)?;
            let read = read.ok_or(CursorError::Wal(WalError::Log(fanwal::Error::Closed)))?;
            let previous_crc = read.meta().previous_checksum.unwrap_or_default();
            let entry = LogEntry::decode_from_slice(&read)?;
            drop(read);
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
            last_sent_commit_offset = commit_offset;
        }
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
                    if !matches!(status.code(), Code::Cancelled | Code::Unavailable) {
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
            self.offsets.set_ack_offset(ack.offset);
            *self.back_off.borrow_mut() = new_back_off(&self.runtime);
        }
    }
}
