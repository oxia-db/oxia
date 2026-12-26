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
use std::rc::Rc;
use std::task::Poll;
use std::time::Instant;

use buffa::Message;
use fanwal::{Cursor, Entry};
use oxia_async::CancellationToken;
use oxia_backoff::backoff::new_back_off;
use oxia_db::{DatabaseReader, DbReader, INVALID_OFFSET, Snapshot};
use oxia_error::Code;
use oxia_metrics::SyncGauge;
use oxia_proto::replication::{Append, LogEntry, SnapshotChunk};
use roble::Fs;

use super::downstream::Target;
use super::snapshot_metrics::SnapshotMetrics;
use crate::error::ShardError;
use crate::leader::quorum::Voter;
use crate::log::{LogReader, to_offset};
use crate::replica::Replica;
use crate::rpc::{ReplicateClient, ReplicateStreamProvider, SendSnapshotClient};
use crate::shard::ShardEnv;

/// The state of a [`Downstream`](super::Downstream).
pub(super) struct Sending<F: Fs, R> {
    ctx: CancellationToken,
    env: Rc<ShardEnv<F, R>>,
    term: i64,
    log: LogReader,
    /// What a snapshot is taken of.
    db: DbReader<F>,
    member: String,
    target: Target,
    /// Where the acks go, if they are votes.
    voter: Option<Voter>,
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
        replica: &Replica<F, R>,
        member: String,
        target: Target,
        ack_offset: i64,
        ack_offset_gauge: SyncGauge,
    ) -> Self {
        let env = replica.env();
        let shard = match &target {
            Target::Follower { .. } => env.shard,
            Target::Observer { shard, .. } => *shard,
        };
        let observer = target.is_observer();
        let metrics = SnapshotMetrics::new(observer, &env.namespace, shard, &member);
        Sending {
            ctx,
            env: Rc::clone(env),
            term: replica.term().number,
            log: replica.log().clone(),
            db: replica.reader().clone(),
            member,
            target,
            voter: None,
            shard,
            ack_offset: Cell::new(ack_offset),
            ack_offset_gauge,
            acknowledged: Cell::new(false),
            metrics,
        }
    }

    /// The last entry that the member holds, for all that the leader knows.
    pub(super) fn ack_offset(&self) -> i64 {
        self.ack_offset.get()
    }

    /// The acks go to `voter`, if they are votes, and are reported, from now on.
    pub(super) fn join(&mut self, voter: Option<Voter>) {
        self.voter = voter;
        self.ack_offset_gauge.record(self.ack_offset());
    }

    /// Sends a stream after another, until it is cancelled.
    pub(super) async fn run(self) {
        let (env, term) = (&self.env, self.term);
        let mut back_off = new_back_off();
        // Set until a snapshot is installed
        let mut needs_snapshot = self.target.needs_snapshot();
        loop {
            let result = self.send_from_last_ack(&mut needs_snapshot).await;
            if self.ctx.is_cancelled() {
                return;
            }
            let Err(error) = result else { continue };
            // The log trimmed the entries that the member needs: it gets a snapshot at
            // once
            if matches!(error, ShardError::Log(fanwal::Error::Trimmed { .. })) {
                needs_snapshot = true;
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
                back_off = new_back_off();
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
                namespace = self.env.namespace,
                shard = self.shard,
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
        if let Some(voter) = &self.voter {
            voter.ack(offset);
        }
    }

    /// Sends a snapshot, if the member needs one, then the entries after its last
    /// ack. A sent snapshot clears `needs_snapshot`.
    async fn send_from_last_ack(&self, needs_snapshot: &mut bool) -> Result<(), ShardError> {
        // A member of a split child starts from a snapshot of the parent that
        // holds an entry: installing it records the split filter, and the
        // member's log starts after that entry
        let holds_none = self.ack_offset.get() == INVALID_OFFSET;
        let seeding = self.target.is_observer() && holds_none;
        if seeding {
            let mut commit = self.log.subscribe_quorum_commit();
            let committed = self.ctx.run_until_cancelled(commit.wait(0));
            committed.await.ok_or(ShardError::StreamEnded)?;
        }
        // A member that holds nothing, of a log that doesn't start at the first entry,
        // needs one too
        if *needs_snapshot || seeding || holds_none && self.log.start_offset() > 0 {
            let timer = self.metrics.transfer_time.timer();
            if let Err(error) = self.send_snapshot().await {
                timer.discard();
                self.metrics.failed.inc();
                return Err(error);
            }
            timer.stop();
            *needs_snapshot = false;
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
        let env = &self.env;
        let opened = env.config.rpc.send_snapshot(
            &self.member,
            &env.namespace,
            self.shard,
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
        let (env, term) = (&self.env, self.term);
        let mut chunks_count = 0u64;
        let mut total_size = 0u64;
        let start = Instant::now();
        while let Some(chunk) = snapshot.next().await? {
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
        }
        tracing::debug!(
            namespace = env.namespace,
            shard = self.shard,
            follower = self.member,
            "Sent the complete snapshot, waiting for response"
        );
        let response = stream.close_and_recv().await?;
        let elapsed = start.elapsed();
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

    async fn send_entries(&self, cursor: &mut Cursor) -> Result<(), ShardError> {
        let env = &self.env;
        let stream = env.config.rpc.get_replicate_stream(
            &self.member,
            &env.namespace,
            self.shard,
            self.term,
            self.split_metadata(),
        );
        let stream = stream.await?;
        tracing::info!(
            namespace = env.namespace,
            shard = self.shard,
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
        let mut commit = self.log.subscribe_quorum_commit();
        let mut sent_commit_offset = INVALID_OFFSET;
        loop {
            let advanced = sent_commit_offset + 1;
            let read = tokio::select! {
                biased;
                read = cursor.next() => Some(read?.ok_or(fanwal::Error::Closed)?),
                () = commit.wait(advanced), if self.target.advertises_commit() => None,
            };
            let commit_offset = self.log.quorum_commit_offset();
            let append = self.append_of(read, commit_offset)?;
            stream.send(&append).await?;
            sent_commit_offset = commit_offset;
        }
    }

    /// The message that sends the entry `read`, if any, and the commit offset.
    fn append_of(&self, read: Option<Entry>, commit_offset: i64) -> Result<Append, ShardError> {
        let mut append = Append {
            term: self.term,
            commit_offset,
            cumulative_acks_supported: true,
            ..Append::default()
        };
        if let Some(read) = read {
            let entry = LogEntry::decode_from_slice(&read);
            let entry = entry.map_err(|source| ShardError::InvalidEntry {
                offset: to_offset(read.offset()),
                source,
            })?;
            tracing::debug!(
                namespace = self.env.namespace,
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

    async fn receive_acks(&self, stream: &R::Replicate) -> Result<(), ShardError> {
        let (env, term) = (&self.env, self.term);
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
