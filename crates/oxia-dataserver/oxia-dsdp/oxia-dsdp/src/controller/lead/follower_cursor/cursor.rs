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
use oxia_backoff::backoff::new_back_off;
use oxia_error::Code;
use oxia_proto::replication::{Append, LogEntry, SnapshotChunk};
use oxia_rt::Runtime;
use roble::Fs;

use super::follower_cursor::{Offsets, Role, SnapshotMetrics};
use crate::controller::lead::quorum_ack_tracker::{CursorAcker, ProgressWaiter, QuorumAckTracker};
use crate::error::{CursorError, QuorumAckError};
use crate::rpc::rpc_provider::{ReplicateClient, ReplicateStreamProvider, SendSnapshotClient};
use oxia_db::Db;
use oxia_db::kvstore::Snapshot;
use oxia_wal::{INVALID_OFFSET, Reader, Wal};

pub(super) struct Cursor<F: Fs, R> {
    pub(super) runtime: Runtime,
    pub(super) term: i64,
    pub(super) follower: String,
    pub(super) namespace: String,
    pub(super) shard: i64,
    pub(super) provider: Rc<R>,
    pub(super) tracker: Rc<QuorumAckTracker>,
    pub(super) acker: RefCell<CursorAcker>,
    pub(super) wal: Rc<Wal<F>>,
    pub(super) db: Rc<Db<F>>,
    pub(super) offsets: Rc<Offsets>,
    pub(super) role: Role,
    pub(super) back_off: RefCell<ExponentialBackoff>,
    pub(super) closing: Cell<bool>,
    pub(super) sending_snapshot: Cell<bool>,
    /// Whether the follower can't tail the log until it installs a snapshot,
    /// even if the log has every entry: it isn't a member of the shard, or a
    /// snapshot has to replace its entries.
    pub(super) needs_snapshot: Cell<bool>,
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
            if error.is_not_member() {
                tracing::warn!(
                    namespace = self.namespace,
                    shard = self.shard,
                    term = self.term,
                    follower = self.follower,
                    "Follower reported not-member status, resetting ack offset to trigger snapshot"
                );
                // It rejects the entries until it has the term, which the
                // snapshot holds
                self.needs_snapshot.set(true);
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
        if self.should_send_snapshot() {
            let timer = self.snapshot_metrics.transfer_time.timer();
            if let Err(error) = self.send_snapshot().await {
                timer.discard();
                self.snapshot_metrics.failed.inc();
                return Err(error);
            }
            timer.stop();
        }
        if seeding && self.offsets.ack_offset.get() == INVALID_OFFSET {
            return Err(CursorError::SnapshotWithoutEntry);
        }
        self.stream_entries().await
    }

    fn should_send_snapshot(&self) -> bool {
        let ack_offset = self.offsets.ack_offset.get();
        let wal_first_offset = self.wal.first_offset();
        let commit_offset = self.tracker.commit_offset();
        if self.needs_snapshot.get() {
            tracing::info!(
                namespace = self.namespace,
                shard = self.shard,
                term = self.term,
                follower = self.follower,
                leader_commit_offset = commit_offset,
                "Sending snapshot to a follower that can't tail the log"
            );
            true
        } else if ack_offset == INVALID_OFFSET && commit_offset >= 0 {
            // A split child must be seeded with a snapshot instead
            if wal_first_offset == 0 && !self.role.observer {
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
        self.needs_snapshot.set(false);
        self.snapshot_metrics.completed.inc();
        Ok(())
    }

    async fn stream_entries(&self) -> Result<(), CursorError> {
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
        if !self.role.observer && !self.role.advertise_commit {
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
