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
//! A follower that is empty, or behind the first entry of the log, gets a
//! snapshot of the leader's database first.
//!
//! The cursor of an observer, such as a member of a split child, doesn't count
//! for the commit offset, and seeds the observer with a snapshot.
//!
//! A cursor records the snapshots that it sends, as Go's does: under
//! `oxia_server_snapshots_*`, or `oxia_server_observer_snapshots_*` for an
//! observer.

use std::cell::{Cell, RefCell};
use std::convert::Infallible;
use std::future::poll_fn;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use backon::ExponentialBackoff;
use buffa::Message;
use oxia_common::constant::{
    METADATA_SPLIT_HASH_RANGE_MAX, METADATA_SPLIT_HASH_RANGE_MIN,
    METADATA_SPLIT_PARENT_HASH_RANGE_MAX, METADATA_SPLIT_PARENT_HASH_RANGE_MIN, ProtocolError,
};
use oxia_common::failpoint;
use oxia_common::metric::{
    Counter, KeyValue, LatencyHistogram, SyncGauge, Unit, new_counter, new_latency_histogram,
};
use oxia_common::rpc::grpc::{Code, Status};
use oxia_common::time::backoff::new_back_off;
use oxia_proto::io::oxia::proto::v1::Int32HashRange;
use oxia_proto::replication::{Append, LogEntry, SnapshotChunk};
use oxia_runtime::{JoinHandle, Runtime};
use roble::Fs;
use tokio::sync::oneshot;

use super::quorum_ack_tracker::{
    CursorAcker, ProgressWaiter, QuorumAckError, QuorumAckTracker, new_no_op_cursor_acker,
};
use crate::db::kvstore::Snapshot;
use crate::db::{Db, DbError};
use crate::rpc::rpc_provider::{ReplicateClient, ReplicateStreamProvider, SendSnapshotClient};
use crate::wal::{INVALID_OFFSET, Reader, Wal, WalError};

/// The failpoint that holds back, for its [`Duration`], the advertisement of a
/// commit offset to a follower at the head of the log, as Go's
/// `followerCursor.holdBackCommitAdvertisement`: a new entry ends the wait
/// and carries the commit offset. A test sets it to see a follower behind on
/// the commit offset.
pub const HOLD_BACK_COMMIT_ADVERTISEMENT: &str = "followerCursor.holdBackCommitAdvertisement";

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
    /// The gauge that the leader reads the ack offset from, once it gave it.
    ack_offset_gauge: RefCell<Option<SyncGauge>>,
}

impl Offsets {
    fn set_ack_offset(&self, ack_offset: i64) {
        self.ack_offset.set(ack_offset);
        if let Some(gauge) = &*self.ack_offset_gauge.borrow() {
            gauge.record(ack_offset);
        }
    }
}

/// What a cursor records of the snapshots that it sends, as Go's
/// `followerCursor` does.
struct SnapshotMetrics {
    transfer_time: LatencyHistogram,
    started: Counter,
    completed: Counter,
    failed: Counter,
    bytes_sent: Counter,
}

impl SnapshotMetrics {
    fn new(observer: bool, namespace: &str, shard: i64, follower: &str) -> Self {
        let labels = [
            KeyValue::new("namespace", namespace.to_owned()),
            KeyValue::new("shard", shard),
            KeyValue::new("follower", follower.to_owned()),
        ];
        let count = Unit::NONE;
        if observer {
            SnapshotMetrics {
                transfer_time: new_latency_histogram(
                    "oxia_server_observer_snapshots_transfer_time",
                    "The time taken to transfer a full snapshot to an observer",
                    &labels,
                ),
                started: new_counter(
                    "oxia_server_observer_snapshots_started_count",
                    "The number of DB snapshots started for observers",
                    count,
                    &labels,
                ),
                completed: new_counter(
                    "oxia_server_observer_snapshots_completed_count",
                    "The number of DB snapshots completed for observers",
                    count,
                    &labels,
                ),
                failed: new_counter(
                    "oxia_server_observer_snapshots_failed_count",
                    "The number of DB snapshots failed for observers",
                    count,
                    &labels,
                ),
                bytes_sent: new_counter(
                    "oxia_server_observer_snapshots_sent",
                    "The amount of data sent as snapshot to observers",
                    Unit::BYTES,
                    &labels,
                ),
            }
        } else {
            SnapshotMetrics {
                transfer_time: new_latency_histogram(
                    "oxia_server_snapshots_transfer_time",
                    "The time taken to transfer a full snapshot",
                    &labels,
                ),
                started: new_counter(
                    "oxia_server_snapshots_started_count",
                    "The number of DB snapshots started",
                    count,
                    &labels,
                ),
                completed: new_counter(
                    "oxia_server_snapshots_completed_count",
                    "The number of DB snapshots completed",
                    count,
                    &labels,
                ),
                failed: new_counter(
                    "oxia_server_snapshots_failed_count",
                    "The number of DB snapshots failed",
                    count,
                    &labels,
                ),
                bytes_sent: new_counter(
                    "oxia_server_snapshots_sent",
                    "The amount of data sent as snapshot",
                    Unit::BYTES,
                    &labels,
                ),
            }
        }
    }
}

impl FollowerCursor {
    /// Starts the cursor of `follower`, which holds the entries up to
    /// `ack_offset`, for `shard` of `namespace` in `term`, as Go's
    /// `NewFollowerCursor`: it streams the entries of `wal` through
    /// `provider`, and acknowledges them to `tracker`. A follower that needs
    /// one gets a snapshot of `db` first. With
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
        db: Rc<Db<F>>,
        ack_offset: i64,
        advertise_commit: bool,
    ) -> Result<Self, QuorumAckError> {
        let acker = tracker.new_cursor_acker(ack_offset)?;
        let role = Role {
            observer: false,
            advertise_commit,
            split_metadata: Vec::new(),
        };
        Ok(Self::start(
            runtime, follower, term, namespace, shard, provider, tracker, wal, db, ack_offset,
            acker, role,
        ))
    }

    /// Starts the cursor of `follower`, an observer that doesn't count for the
    /// commit offset, as Go's `NewObserverFollowerCursor`: the member of a
    /// split child, `shard`, that holds the entries up to `ack_offset`. Its
    /// streams carry `split_hash_range`, the range of the child, and
    /// `split_parent_hash_range`, the one of the parent if known, which the
    /// observer filters what it gets with. An observer that holds no entry is
    /// seeded with a snapshot that holds one, once the leader commits one, and
    /// it always gets the advances of the commit offset.
    #[allow(clippy::too_many_arguments)]
    pub fn new_observer<F: Fs + 'static, R: ReplicateStreamProvider + 'static>(
        runtime: &Runtime,
        follower: &str,
        term: i64,
        namespace: &str,
        shard: i64,
        provider: Rc<R>,
        tracker: &Rc<QuorumAckTracker>,
        wal: Rc<Wal<F>>,
        db: Rc<Db<F>>,
        ack_offset: i64,
        split_hash_range: Option<&Int32HashRange>,
        split_parent_hash_range: Option<&Int32HashRange>,
    ) -> Self {
        let role = Role {
            observer: true,
            advertise_commit: false,
            split_metadata: split_metadata(split_hash_range, split_parent_hash_range),
        };
        Self::start(
            runtime,
            follower,
            term,
            namespace,
            shard,
            provider,
            tracker,
            wal,
            db,
            ack_offset,
            new_no_op_cursor_acker(),
            role,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn start<F: Fs + 'static, R: ReplicateStreamProvider + 'static>(
        runtime: &Runtime,
        follower: &str,
        term: i64,
        namespace: &str,
        shard: i64,
        provider: Rc<R>,
        tracker: &Rc<QuorumAckTracker>,
        wal: Rc<Wal<F>>,
        db: Rc<Db<F>>,
        ack_offset: i64,
        acker: CursorAcker,
        role: Role,
    ) -> Self {
        let offsets = Rc::new(Offsets {
            last_pushed: Cell::new(ack_offset),
            ack_offset: Cell::new(ack_offset),
            ack_offset_gauge: RefCell::new(None),
        });
        let snapshot_metrics = SnapshotMetrics::new(role.observer, namespace, shard, follower);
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
            db,
            offsets: Rc::clone(&offsets),
            role,
            back_off: RefCell::new(new_back_off(runtime)),
            closing: Cell::new(false),
            sending_snapshot: Cell::new(false),
            snapshot_metrics,
        };
        let (close, closed) = oneshot::channel();
        let run = runtime.spawn(async move {
            let mut closed = pin!(closed);
            let mut run = pin!(cursor.run());
            poll_fn(|cx| {
                if !cursor.closing.get() && closed.as_mut().poll(cx).is_ready() {
                    cursor.closing.set(true);
                }
                if cursor.closing.get() && !cursor.sending_snapshot.get() {
                    return Poll::Ready(());
                }
                run.as_mut().poll(cx)
            })
            .await;
        });
        FollowerCursor {
            shard,
            offsets,
            close,
            run,
        }
    }

    /// Stops the cursor, as Go's `Close`, and waits for its task to end: the
    /// stream to the follower is cancelled, and a snapshot being sent is
    /// closed, which removes its files.
    pub async fn close(self) {
        let FollowerCursor { close, run, .. } = self;
        drop(close);
        run.await;
    }

    /// The shard of the cursor, as Go's `ShardId`.
    #[must_use]
    pub fn shard_id(&self) -> i64 {
        self.shard
    }

    /// The offset of the last entry sent to the follower, as Go's
    /// `LastPushed`.
    #[must_use]
    pub fn last_pushed(&self) -> i64 {
        self.offsets.last_pushed.get()
    }

    /// The offset of the last entry that the follower acknowledged, as Go's
    /// `AckOffset`.
    #[must_use]
    pub fn ack_offset(&self) -> i64 {
        self.offsets.ack_offset.get()
    }

    /// Reports the ack offset to `gauge`, from now on until the cursor ends,
    /// which unregisters it, as Go's leader registers the gauge of the ack
    /// offset of each of its cursors.
    pub fn report_ack_offset(&self, gauge: SyncGauge) {
        gauge.record(self.offsets.ack_offset.get());
        *self.offsets.ack_offset_gauge.borrow_mut() = Some(gauge);
    }
}

/// What kind of follower a cursor streams to.
#[derive(Debug)]
struct Role {
    /// An observer, such as a member of a split child, which always gets the
    /// advances of the commit offset.
    observer: bool,
    /// Whether a regular follower gets the advances of the commit offset too,
    /// as the term pins `FEATURE_COMMIT_ADVERTISEMENT`.
    advertise_commit: bool,
    /// The headers of the streams of a split observer.
    split_metadata: Vec<(&'static str, String)>,
}

/// The headers of the streams of a split observer, as Go's `withSplitMetadata`:
/// the hash range of the child, and the one of the parent if known. None for
/// any other follower.
fn split_metadata(
    split_hash_range: Option<&Int32HashRange>,
    split_parent_hash_range: Option<&Int32HashRange>,
) -> Vec<(&'static str, String)> {
    let Some(range) = split_hash_range else {
        return Vec::new();
    };
    let mut metadata = vec![
        (
            METADATA_SPLIT_HASH_RANGE_MIN,
            range.min_hash_inclusive.to_string(),
        ),
        (
            METADATA_SPLIT_HASH_RANGE_MAX,
            range.max_hash_inclusive.to_string(),
        ),
    ];
    if let Some(parent) = split_parent_hash_range {
        metadata.push((
            METADATA_SPLIT_PARENT_HASH_RANGE_MIN,
            parent.min_hash_inclusive.to_string(),
        ));
        metadata.push((
            METADATA_SPLIT_PARENT_HASH_RANGE_MAX,
            parent.max_hash_inclusive.to_string(),
        ));
    }
    metadata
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
    db: Rc<Db<F>>,
    offsets: Rc<Offsets>,
    role: Role,
    back_off: RefCell<ExponentialBackoff>,
    closing: Cell<bool>,
    sending_snapshot: Cell<bool>,
    snapshot_metrics: SnapshotMetrics,
}

impl<F: Fs + 'static, R: ReplicateStreamProvider> Cursor<F, R> {
    async fn run(&self) {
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
        if ack_offset == INVALID_OFFSET && commit_offset >= 0 {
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
        if let Some(delay) = failpoint::eval::<Duration>(HOLD_BACK_COMMIT_ADVERTISEMENT) {
            let next_entry = waiter.wait_for_head_offset(current_offset + 1);
            if let Ok(result) = self.runtime.timeout(delay, next_entry).await {
                result?;
            }
        }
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
            self.offsets.set_ack_offset(ack.offset);
            *self.back_off.borrow_mut() = new_back_off(&self.runtime);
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
    /// The database failed to take or read the snapshot.
    #[error("{0}")]
    Db(#[from] DbError),
    /// The cursor closed while it sent a snapshot.
    #[error("the follower cursor closed")]
    Closed,
    /// The snapshot that seeded a split child holds no entry of the parent:
    /// the database had not applied the committed one yet.
    #[error("the snapshot sent to the split child holds no entry of the parent")]
    SnapshotWithoutEntry,
}

impl CursorError {
    fn is_not_member(&self) -> bool {
        matches!(self, CursorError::Rpc(status)
            if ProtocolError::from_status(status) == Some(ProtocolError::NodeIsNotMember))
    }
}

#[cfg(test)]
mod tests;
