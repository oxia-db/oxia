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

//! The cursor of a follower, which the leader holds, and the metrics of its snapshots.

use std::cell::{Cell, RefCell};
use std::convert::Infallible;
use std::future::poll_fn;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use oxia_backoff::backoff::new_back_off;
use oxia_error::ProtocolError;
use oxia_error::Status;
use oxia_metrics::{
    Counter, KeyValue, LatencyHistogram, SyncGauge, Unit, new_counter, new_latency_histogram,
};
use oxia_proto::io::oxia::proto::v1::Int32HashRange;
use oxia_rpc::grpc::{
    METADATA_SPLIT_HASH_RANGE_MAX, METADATA_SPLIT_HASH_RANGE_MIN,
    METADATA_SPLIT_PARENT_HASH_RANGE_MAX, METADATA_SPLIT_PARENT_HASH_RANGE_MIN,
};
use oxia_rt::{JoinHandle, Runtime};
use roble::Fs;
use tokio::sync::oneshot;

use super::cursor::Cursor;
use crate::controller::lead::quorum_ack_tracker::{
    CursorAcker, QuorumAckError, QuorumAckTracker, new_no_op_cursor_acker,
};
use crate::rpc::rpc_provider::ReplicateStreamProvider;
use oxia_db::{Db, DbError};
use oxia_wal::{Wal, WalError};

/// The failpoint, compio-sim's `buggify!`, that holds back, for the [`Duration`]
/// that a test forces, the advertisement of a
/// commit offset to a follower at the head of the log, as Go's
/// `followerCursor.holdBackCommitAdvertisement`: a new entry ends the wait
/// and carries the commit offset. A test sets it to see a follower behind on
/// the commit offset.
///
/// [`Duration`]: std::time::Duration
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
pub(super) struct Offsets {
    pub(super) last_pushed: Cell<i64>,
    pub(super) ack_offset: Cell<i64>,
    /// The gauge that the leader reads the ack offset from, once it gave it.
    ack_offset_gauge: RefCell<Option<SyncGauge>>,
}

impl Offsets {
    pub(super) fn set_ack_offset(&self, ack_offset: i64) {
        self.ack_offset.set(ack_offset);
        if let Some(gauge) = &*self.ack_offset_gauge.borrow() {
            gauge.record(ack_offset);
        }
    }
}

/// What a cursor records of the snapshots that it sends, as Go's
/// `followerCursor` does.
pub(super) struct SnapshotMetrics {
    pub(super) transfer_time: LatencyHistogram,
    pub(super) started: Counter,
    pub(super) completed: Counter,
    pub(super) failed: Counter,
    pub(super) bytes_sent: Counter,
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
pub(super) struct Role {
    /// An observer, such as a member of a split child, which always gets the
    /// advances of the commit offset.
    pub(super) observer: bool,
    /// Whether a regular follower gets the advances of the commit offset too,
    /// as the term pins `FEATURE_COMMIT_ADVERTISEMENT`.
    pub(super) advertise_commit: bool,
    /// The headers of the streams of a split observer.
    pub(super) split_metadata: Vec<(&'static str, String)>,
}

/// The headers of the streams of a split observer, as Go's `withSplitMetadata`:
/// the hash range of the child, and the one of the parent if known. None for
/// any other follower.
pub(super) fn split_metadata(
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
    pub(super) fn is_not_member(&self) -> bool {
        matches!(self, CursorError::Rpc(status)
            if ProtocolError::from_status(status) == Some(ProtocolError::NodeIsNotMember))
    }
}

#[cfg(test)]
#[path = "../../../test/controller/lead/follower_cursor/follower_cursor.rs"]
mod tests;
