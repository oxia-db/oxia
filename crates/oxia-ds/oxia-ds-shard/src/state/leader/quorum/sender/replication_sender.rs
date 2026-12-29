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
use std::mem;
use std::pin::pin;
use std::task::Poll;
use std::time::Instant;

use buffa::{Message, MessageView};
use bytes::Bytes;
use fanwal::{Cursor, Entry};
use oxia_async::CancellationToken;
use oxia_backoff::backoff::new_back_off;
use oxia_ds_db::{DatabaseReader, DbReader, INVALID_OFFSET, Snapshot};
use oxia_error::{Code, ProtocolError};
use oxia_metrics::SyncGauge;
use oxia_proto::replication::{Append, LogEntryView, SnapshotChunk};
use roble::Fs;

use super::snapshot_metrics::SnapshotMetrics;
use super::target::Target;
use crate::Shard;
use crate::error::ShardError;
use crate::log::{Log, WatchedOffset, to_offset};
use crate::state::leader::quorum::Voter;
use crate::transport::ReplicationProvider;
use crate::transport::{ReplicateClient, SendSnapshotClient};

/// The key of `Append.entry`: field 2, length-delimited.
const APPEND_ENTRY_KEY: u8 = (2 << 3) | 2;

/// Leader → another member: it sends the durable entries of the log after the last ack of the member, a stream
/// after another. A member that needs entries that the log trimmed gets a snapshot first.
///
/// The quorum has it [run](Self::run) in a [`Tasks`](oxia_async::Tasks) of its own, for each member. Their close
/// cancels the stream, and waits until the files of a snapshot that it sends are gone.
pub(in crate::state::leader::quorum) struct ReplicationSender<
    F: Fs + 'static,
    R: ReplicationProvider + 'static,
> {
    pub(in crate::state::leader::quorum) ctx: CancellationToken,
    pub(in crate::state::leader::quorum) shard: Shard<F, R>,
    pub(in crate::state::leader::quorum) term: i64,
    pub(in crate::state::leader::quorum) log: Log,
    pub(in crate::state::leader::quorum) committed: WatchedOffset,
    /// What a snapshot is taken of.
    pub(in crate::state::leader::quorum) db: DbReader<F>,
    pub(in crate::state::leader::quorum) member: String,
    pub(in crate::state::leader::quorum) target: Target,
    /// Where the acks go, if they are votes.
    pub(in crate::state::leader::quorum) voter: Option<Voter>,
    /// The shard of the member: that of the leader, unless it observes for another.
    pub(in crate::state::leader::quorum) target_shard: i64,
    /// The last entry that the member holds, for all that the leader knows.
    pub(in crate::state::leader::quorum) ack_offset: Cell<i64>,
    pub(in crate::state::leader::quorum) ack_offset_gauge: SyncGauge,
    /// Whether the member acknowledged an entry since the last failure.
    pub(in crate::state::leader::quorum) acknowledged: Cell<bool>,
    pub(in crate::state::leader::quorum) metrics: SnapshotMetrics,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ReplicationSender<F, R> {
    /// Sends a stream after another, until it is cancelled.
    pub(in crate::state::leader::quorum) async fn run(self) {
        let (shard, term) = (&self.shard, self.term);
        let mut back_off = new_back_off();
        let mut needs_snapshot = false;
        loop {
            let result = self.send_from_last_ack(needs_snapshot).await;
            if self.ctx.is_cancelled() {
                return;
            }
            let Err(error) = result else { continue };
            // The log trimmed the entries that the member needs: it gets a snapshot at
            // once
            needs_snapshot = matches!(error, ShardError::LogFailed(fanwal::Error::Trimmed { .. }));
            if needs_snapshot {
                tracing::info!(
                    namespace = shard.inner.namespace,
                    shard = self.target_shard,
                    term,
                    follower = self.member,
                    follower_ack_offset = self.ack_offset.get(),
                    "The leader trimmed the entries that the follower needs, sending a snapshot"
                );
                continue;
            }
            // It lost its files, or never had any
            if let ShardError::FollowerCallFailed(status) = &error
                && ProtocolError::from_status(status) == Some(ProtocolError::NodeIsNotMember)
            {
                tracing::warn!(
                    namespace = shard.inner.namespace,
                    shard = self.target_shard,
                    term,
                    follower = self.member,
                    "Follower reported not-member status, resetting ack offset to trigger snapshot"
                );
                self.restart(INVALID_OFFSET);
                needs_snapshot = true;
            }
            if self.acknowledged.take() {
                back_off = new_back_off();
            }
            let retry_after = back_off.next().unwrap_or_default();
            tracing::warn!(
                namespace = shard.inner.namespace,
                shard = self.target_shard,
                term,
                follower = self.member,
                %error,
                ?retry_after,
                "Error while pushing entries to follower"
            );
            let sleep = oxia_rt::sleep(retry_after);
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
        if let Some(voter) = &self.voter {
            voter.restart(offset);
        }
    }

    /// The member acknowledged the entries up to `offset`. An ack past the log is ignored: no
    /// leader sent it that entry.
    fn ack(&self, offset: i64) {
        if offset > self.log.durable_offset() {
            tracing::warn!(
                namespace = self.shard.inner.namespace,
                shard = self.target_shard,
                term = self.term,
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
    }

    /// Sends a snapshot, if the member needs one, then the entries after its last
    /// ack.
    async fn send_from_last_ack(&self, needs_snapshot: bool) -> Result<(), ShardError> {
        // A member of a split child starts from a snapshot of the parent that
        // holds an entry: installing it records the split filter, and the
        // member's log starts after that entry
        let holds_none = self.ack_offset.get() == INVALID_OFFSET;
        let seeding = self.target.is_observer() && holds_none;
        if seeding {
            let mut commit = self.committed.subscribe();
            let committed = self.ctx.run_until_cancelled(commit.wait(0));
            committed.await.ok_or(ShardError::StreamEnded)?;
        }
        // A member that holds nothing, of a log that doesn't start at the first entry,
        // needs one too
        if needs_snapshot || seeding || holds_none && self.log.start_offset() > 0 {
            let timer = self.metrics.transfer_time.timer();
            if let Err(error) = self.send_snapshot().await {
                timer.discard();
                self.metrics.failed.inc();
                return Err(error);
            }
            timer.stop();
            if seeding && self.ack_offset.get() == INVALID_OFFSET {
                return Err(ShardError::SnapshotWithoutEntry);
            }
        }
        // A cursor for each stream: a snapshot can take the member back
        let mut cursor = self.log.cursor(self.ack_offset.get() + 1)?;
        // Dropped, a stream is cancelled, and nothing else is left of it
        let streamed = self.ctx.run_until_cancelled(self.send_entries(&mut cursor));
        streamed.await.unwrap_or(Err(ShardError::StreamEnded))
    }

    async fn send_snapshot(&self) -> Result<(), ShardError> {
        self.metrics.started.inc();
        let shard = &self.shard;
        let opened = shard.inner.config.replication_provider.send_snapshot(
            &self.member,
            &shard.inner.namespace,
            self.target_shard,
            self.term,
            self.split_metadata(),
        );
        let opened = self.ctx.run_until_cancelled(opened).await;
        let stream = opened.ok_or(ShardError::StreamEnded)??;
        let mut snapshot = self.db.snapshot().await?;
        let sent = self.send_snapshot_chunks(stream, &mut snapshot);
        let sent = self.ctx.run_until_cancelled(sent).await;
        // Its files go, whether it was sent or not
        let closed = snapshot.close().await;
        sent.unwrap_or(Err(ShardError::StreamEnded))
            .and(closed.map_err(ShardError::from))
    }

    async fn send_snapshot_chunks(
        &self,
        stream: R::Snapshot,
        snapshot: &mut Snapshot<F>,
    ) -> Result<(), ShardError> {
        let (shard, term) = (&self.shard, self.term);
        let mut chunks_count = 0u64;
        let mut total_size = 0u64;
        let start = Instant::now();
        while let Some(chunk) = snapshot.next().await? {
            tracing::debug!(
                namespace = shard.inner.namespace,
                shard = self.target_shard,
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
        }
        tracing::debug!(
            namespace = shard.inner.namespace,
            shard = self.target_shard,
            follower = self.member,
            "Sent the complete snapshot, waiting for response"
        );
        let response = stream.close_and_recv().await?;
        let elapsed = start.elapsed();
        tracing::info!(
            namespace = shard.inner.namespace,
            shard = self.target_shard,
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

    async fn send_entries(&self, cursor: &mut Cursor) -> Result<(), ShardError> {
        let shard = &self.shard;
        let stream = shard
            .inner
            .config
            .replication_provider
            .get_replicate_stream(
                &self.member,
                &shard.inner.namespace,
                self.target_shard,
                self.term,
                self.split_metadata(),
            );
        let stream = stream.await?;
        tracing::info!(
            namespace = shard.inner.namespace,
            shard = self.target_shard,
            term = self.term,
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
    ) -> Result<(), ShardError> {
        let advertises_commit = match &self.target {
            Target::Follower { advertise_commit } => *advertise_commit,
            Target::Observer { .. } => true,
        };
        let mut commit = self.committed.subscribe();
        let mut sent_commit_offset = INVALID_OFFSET;
        loop {
            let advanced = sent_commit_offset + 1;
            let read = tokio::select! {
                biased;
                read = cursor.next() => Some(read?.ok_or(fanwal::Error::Closed)?),
                () = commit.wait(advanced), if advertises_commit => None,
            };
            let commit_offset = self.committed.get();
            let append = self.append_of(read, commit_offset)?;
            stream.send(append).await?;
            sent_commit_offset = commit_offset;
        }
    }

    /// The encoded `Append` that sends the entry `read`, if any, and the commit offset.
    fn append_of(&self, read: Option<Entry>, commit_offset: i64) -> Result<Bytes, ShardError> {
        let mut append = Append {
            term: self.term,
            commit_offset,
            cumulative_acks_supported: true,
            ..Append::default()
        };
        let Some(read) = read else {
            return Ok(append.encode_to_bytes());
        };
        let entry = LogEntryView::decode_view(&read);
        let entry = entry.map_err(|source| ShardError::EntryInvalid {
            offset: to_offset(read.offset()),
            source,
        })?;
        tracing::debug!(
            namespace = self.shard.inner.namespace,
            shard = self.target_shard,
            follower = self.member,
            offset = entry.offset,
            "Sending entries to follower"
        );
        append.previous_entry_crc = Some(read.meta().previous_checksum.unwrap_or_default());
        // The entry goes as the log holds it, already encoded: decoded into a `LogEntry` and
        // encoded again, it was copied twice for each member. A field may come anywhere in a
        // message, so it follows the others.
        let len = append.encoded_len() as usize
            + 1
            + buffa::encoding::varint_len(read.len() as u64)
            + read.len();
        let mut message = Vec::with_capacity(len);
        append.encode(&mut message);
        message.push(APPEND_ENTRY_KEY);
        buffa::encoding::encode_varint(read.len() as u64, &mut message);
        message.extend_from_slice(&read);
        Ok(Bytes::from(message))
    }

    async fn receive_acks(&self, stream: &R::Replicate) -> Result<(), ShardError> {
        let (shard, term) = (&self.shard, self.term);
        let mut has_acks = false;
        loop {
            let mut next = pin!(stream.recv());
            let received = poll_fn(|cx| {
                let polled = next.as_mut().poll(cx);
                // The acks that came together count once: the member holds the entries up to the last
                let is_last = !matches!(polled, Poll::Ready(Ok(Some(_))));
                if is_last
                    && mem::take(&mut has_acks)
                    && let Some(voter) = &self.voter
                {
                    voter.ack(self.ack_offset.get());
                }
                polled
            });
            let ack = match received.await {
                Ok(Some(ack)) => ack,
                Ok(None) => {
                    tracing::info!(
                        namespace = shard.inner.namespace,
                        shard = self.target_shard,
                        term,
                        follower = self.member,
                        "Ack stream finished"
                    );
                    return Ok(());
                }
                Err(status) => {
                    if !matches!(status.code(), Code::Cancelled | Code::Unavailable) {
                        tracing::warn!(
                            namespace = shard.inner.namespace,
                            shard = self.target_shard,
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
                namespace = shard.inner.namespace,
                shard = self.target_shard,
                follower = self.member,
                offset = ack.offset,
                "Received ack"
            );
            self.ack(ack.offset);
            has_acks = true;
        }
    }
}
