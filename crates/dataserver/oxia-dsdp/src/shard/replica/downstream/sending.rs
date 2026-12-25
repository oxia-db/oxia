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

//! The task that sends the entries to a member.

use std::cell::Cell;
use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;

use buffa::Message;
use fanwal::{Cursor, Entry};
use oxia_async::CancellationToken;
use oxia_backoff::backoff::new_back_off;
use oxia_db::kvstore::Snapshot;
use oxia_error::Code;
use oxia_metrics::SyncGauge;
use oxia_proto::replication::{Append, LogEntry, SnapshotChunk};
use roble::Fs;

use super::downstream::Target;
use super::snapshot_metrics::SnapshotMetrics;
use crate::error::{DownstreamError, WalError};
use crate::rpc::rpc_provider::{ReplicateClient, ReplicateStreamProvider, SendSnapshotClient};
use crate::shard::Storage;
use crate::wal::{INVALID_OFFSET, ShardLog};

/// The state of a [`Downstream`](super::Downstream).
pub(super) struct Sending<F: Fs, R> {
    ctx: CancellationToken,
    storage: Storage<F, R>,
    member: String,
    target: Target,
    /// The shard of the member: that of the leader, unless it observes for another.
    shard: i64,
    /// The last entry that the member holds, for all that the leader knows.
    ack_offset: Cell<i64>,
    ack_offset_gauge: SyncGauge,
    /// Whether the member acknowledged an entry since the last failure.
    acknowledged: Cell<bool>,
    metrics: SnapshotMetrics,
}

impl<F: Fs + 'static, R: ReplicateStreamProvider> Sending<F, R> {
    pub(super) fn new(
        ctx: CancellationToken,
        storage: Storage<F, R>,
        member: String,
        target: Target,
        ack_offset: i64,
        ack_offset_gauge: SyncGauge,
    ) -> Self {
        let shard = match &target {
            Target::Follower { .. } => storage.env.shard,
            Target::Observer { shard, .. } => *shard,
        };
        let observer = target.is_observer();
        let metrics = SnapshotMetrics::new(observer, &storage.env.namespace, shard, &member);
        Sending {
            ctx,
            storage,
            member,
            target,
            shard,
            ack_offset: Cell::new(ack_offset),
            ack_offset_gauge,
            acknowledged: Cell::new(false),
            metrics,
        }
    }

    /// Sends a stream after another, until it is cancelled.
    pub(super) async fn run(self) {
        let (env, term) = (&self.storage.env, self.storage.term);
        let mut back_off = new_back_off(&env.runtime);
        let mut needs_snapshot = false;
        loop {
            let result = self.send_from_last_ack(needs_snapshot).await;
            if self.ctx.is_cancelled() {
                return;
            }
            let Err(error) = result else { continue };
            // The log trimmed the entries that the member needs: it gets a snapshot at
            // once
            needs_snapshot = matches!(
                error,
                DownstreamError::Wal(WalError::Log(fanwal::Error::Trimmed { .. }))
            );
            if needs_snapshot {
                tracing::info!(
                    namespace = env.namespace,
                    shard = self.shard,
                    term,
                    follower = self.member,
                    follower_ack_offset = self.ack_offset.get(),
                    "The leader trimmed the entries that the follower needs, sending a snapshot"
                );
                continue;
            }
            if error.is_not_member() {
                tracing::warn!(
                    namespace = env.namespace,
                    shard = self.shard,
                    term,
                    follower = self.member,
                    "Follower reported not-member status, resetting ack offset to trigger snapshot"
                );
                self.restart(INVALID_OFFSET);
                needs_snapshot = true;
            }
            if self.acknowledged.take() {
                back_off = new_back_off(&env.runtime);
            }
            let retry_after = back_off.next().unwrap_or_default();
            tracing::warn!(
                namespace = env.namespace,
                shard = self.shard,
                term,
                follower = self.member,
                %error,
                ?retry_after,
                "Error while pushing entries to follower"
            );
            let sleep = env.runtime.sleep(retry_after);
            if self.ctx.run_until_cancelled(sleep).await.is_none() {
                return;
            }
        }
    }

    /// The member holds the entries up to `offset`, and none after it: a snapshot can
    /// take it back.
    fn restart(&self, offset: i64) {
        self.ack_offset.set(offset);
        self.ack_offset_gauge.record(offset);
        self.target.restart(offset);
    }

    /// The member acknowledged the entries up to `offset`. An ack past the log is ignored: no
    /// leader sent it that entry.
    fn ack(&self, offset: i64) {
        if offset >= self.storage.log.head_offset() {
            tracing::warn!(
                namespace = self.storage.env.namespace,
                shard = self.shard,
                term = self.storage.term,
                follower = self.member,
                offset,
                "Ignoring the ack of an entry past the head of the log"
            );
            return;
        }
        self.acknowledged.set(true);
        let ack_offset = offset.max(self.ack_offset.get());
        self.ack_offset.set(ack_offset);
        self.ack_offset_gauge.record(ack_offset);
        self.target.ack(offset);
    }

    /// Sends a snapshot, if the member needs one, then the entries after its last
    /// ack.
    async fn send_from_last_ack(&self, needs_snapshot: bool) -> Result<(), DownstreamError> {
        let log = &self.storage.log;
        // A member of a split child starts from a snapshot of the parent that
        // holds an entry: installing it records the split filter, and the
        // member's log starts after that entry
        let holds_none = self.ack_offset.get() == INVALID_OFFSET;
        let seeding = self.target.is_observer() && holds_none;
        if seeding {
            let mut commit = self.storage.watches.subscribe();
            let committed = self.ctx.run_until_cancelled(commit.wait(0));
            committed.await.ok_or(DownstreamError::Closed)?;
        }
        // A member that holds nothing, of a log that doesn't start at the first entry,
        // needs one too
        if needs_snapshot || seeding || holds_none && log.first_offset() > 0 {
            let timer = self.metrics.transfer_time.timer();
            if let Err(error) = self.send_snapshot().await {
                timer.discard();
                self.metrics.failed.inc();
                return Err(error);
            }
            timer.stop();
            if seeding && self.ack_offset.get() == INVALID_OFFSET {
                return Err(DownstreamError::SnapshotWithoutEntry);
            }
        }
        // A cursor for each stream: a snapshot can take the member back
        let next = u64::try_from(self.ack_offset.get() + 1).unwrap_or(0);
        let mut cursor = log.cursor(next).map_err(WalError::from)?;
        // Dropped, a stream is cancelled, and nothing else is left of it
        let streamed = self.ctx.run_until_cancelled(self.send_entries(&mut cursor));
        streamed.await.unwrap_or(Err(DownstreamError::Closed))
    }

    async fn send_snapshot(&self) -> Result<(), DownstreamError> {
        self.metrics.started.inc();
        let env = &self.storage.env;
        let opened = env.rpc.send_snapshot(
            &self.member,
            &env.namespace,
            self.shard,
            self.storage.term,
            self.split_metadata(),
        );
        let opened = self.ctx.run_until_cancelled(opened).await;
        let stream = opened.ok_or(DownstreamError::Closed)??;
        let mut snapshot = self.storage.sm.snapshot().await?;
        let sent = self.send_snapshot_chunks(stream, &mut snapshot);
        let sent = self.ctx.run_until_cancelled(sent).await;
        // Its files go, whether it was sent or not
        let closed = snapshot.close().await;
        sent.unwrap_or(Err(DownstreamError::Closed))
            .and(closed.map_err(DownstreamError::from))
    }

    async fn send_snapshot_chunks(
        &self,
        stream: R::Snapshot,
        snapshot: &mut Snapshot<F>,
    ) -> Result<(), DownstreamError> {
        let (env, term) = (&self.storage.env, self.storage.term);
        let mut chunks_count = 0u64;
        let mut total_size = 0u64;
        let start = env.runtime.now();
        while snapshot.valid() {
            let chunk = snapshot.chunk().await?;
            tracing::debug!(
                namespace = env.namespace,
                shard = self.shard,
                follower = self.member,
                chunk_name = chunk.name(),
                chunk_size = chunk.content().len(),
                "Sending snapshot chunk"
            );
            let size = chunk.content().len() as u64;
            stream
                .send(&SnapshotChunk {
                    term,
                    name: chunk.name().to_owned().into(),
                    chunk_index: chunk.index(),
                    chunk_count: chunk.total_count(),
                    content: chunk.into_content(),
                    ..SnapshotChunk::default()
                })
                .await?;
            chunks_count += 1;
            total_size += size;
            self.metrics.bytes_sent.add(size);
            snapshot.next();
        }
        tracing::debug!(
            namespace = env.namespace,
            shard = self.shard,
            follower = self.member,
            "Sent the complete snapshot, waiting for response"
        );
        let response = stream.close_and_recv().await?;
        let elapsed = env.runtime.now() - start;
        tracing::info!(
            namespace = env.namespace,
            shard = self.shard,
            term,
            follower = self.member,
            chunks_count,
            total_size,
            ?elapsed,
            throughput = format!("{:.0} B/s", total_size as f64 / elapsed.as_secs_f64()),
            follower_ack_offset = response.ack_offset,
            "Successfully sent snapshot to follower"
        );
        self.restart(response.ack_offset);
        self.metrics.completed.inc();
        Ok(())
    }

    fn split_metadata(&self) -> &[(&'static str, String)] {
        match &self.target {
            Target::Follower { .. } => &[],
            Target::Observer { split_metadata, .. } => split_metadata,
        }
    }

    async fn send_entries(&self, cursor: &mut Cursor) -> Result<(), DownstreamError> {
        let env = &self.storage.env;
        let stream = env.rpc.get_replicate_stream(
            &self.member,
            &env.namespace,
            self.shard,
            self.storage.term,
            self.split_metadata(),
        );
        let stream = stream.await?;
        tracing::info!(
            namespace = env.namespace,
            shard = self.shard,
            term = self.storage.term,
            follower = self.member,
            ack_offset = self.ack_offset.get(),
            "Successfully attached cursor follower"
        );
        // Both at once: a member that waits for its acks to be read may take no more
        // entries
        let mut send = pin!(self.send_each_entry(&stream, cursor));
        let mut receive = pin!(self.receive_acks(&stream));
        let mut acks_ended = false;
        poll_fn(|cx| {
            if !acks_ended && let Poll::Ready(result) = receive.as_mut().poll(cx) {
                result?;
                acks_ended = true;
            }
            send.as_mut().poll(cx)
        })
        .await
    }

    /// Sends the entries that `cursor` reads, which waits at the durable end of the
    /// log: a member never gets an entry that the leader can still lose. There, one
    /// that takes the commit offset on its own gets it as it advances.
    async fn send_each_entry(
        &self,
        stream: &R::Replicate,
        cursor: &mut Cursor,
    ) -> Result<(), DownstreamError> {
        let watches = &self.storage.watches;
        let mut commit = watches.subscribe();
        let mut sent_commit_offset = INVALID_OFFSET;
        loop {
            let advanced = u64::try_from(sent_commit_offset + 1).unwrap_or(0);
            let read = tokio::select! {
                biased;
                read = cursor.next() => {
                    let read = read.map_err(WalError::from)?;
                    Some(read.ok_or(WalError::Log(fanwal::Error::Closed))?)
                }
                () = commit.wait(advanced), if self.target.advertises_commit() => None,
            };
            let commit_offset = watches.commit_offset();
            let append = self.append_of(read, commit_offset)?;
            stream.send(&append).await?;
            sent_commit_offset = commit_offset;
        }
    }

    /// The message that sends the entry `read`, if any, and the commit offset.
    fn append_of(
        &self,
        read: Option<Entry>,
        commit_offset: i64,
    ) -> Result<Append, DownstreamError> {
        let mut append = Append {
            term: self.storage.term,
            commit_offset,
            cumulative_acks_supported: true,
            ..Append::default()
        };
        if let Some(read) = read {
            let entry = LogEntry::decode_from_slice(&read)?;
            tracing::debug!(
                namespace = self.storage.env.namespace,
                shard = self.shard,
                follower = self.member,
                offset = entry.offset,
                "Sending entries to follower"
            );
            append.previous_entry_crc = Some(read.meta().previous_checksum.unwrap_or_default());
            append.entry = entry.into();
        }
        Ok(append)
    }

    async fn receive_acks(&self, stream: &R::Replicate) -> Result<(), DownstreamError> {
        let (env, term) = (&self.storage.env, self.storage.term);
        loop {
            let ack = match stream.recv().await {
                Ok(Some(ack)) => ack,
                Ok(None) => {
                    tracing::info!(
                        namespace = env.namespace,
                        shard = self.shard,
                        term,
                        follower = self.member,
                        "Ack stream finished"
                    );
                    return Ok(());
                }
                Err(status) => {
                    if !matches!(status.code(), Code::Cancelled | Code::Unavailable) {
                        tracing::warn!(
                            namespace = env.namespace,
                            shard = self.shard,
                            term,
                            follower = self.member,
                            error = %status,
                            "Error while receiving acks"
                        );
                    }
                    return Err(status.into());
                }
            };
            tracing::debug!(
                namespace = env.namespace,
                shard = self.shard,
                follower = self.member,
                offset = ack.offset,
                "Received ack"
            );
            self.ack(ack.offset);
        }
    }
}
