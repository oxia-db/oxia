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

//! What a database shares with its readers.

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use oxia_proto::replication::Feature;
use roble::Fs;

use super::in_progress::InProgress;
use super::metrics::Metrics;
use super::term::Term;
use crate::feature::Features;
use crate::kvstore::Kv;
use crate::notifications::Tracker;
use crate::sequences::waiters::SequenceWaiters;
use crate::split::deferred_filter::DeferredSplitFilter;
use crate::split::notifications::InheritedNotifications;

/// The statistics of a database.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// The bytes that the files of the store take.
    pub db_size_bytes: u64,
    /// The reads since the database opened.
    pub read_ops_total: u64,
    /// The operations of the writes since the database opened.
    pub write_ops_total: u64,
    /// Whether the shard is a split child that still holds records of its
    /// parent outside its hash range: it can't be split until it deletes them.
    pub split_filter_pending: bool,
}

/// The target of the logs of the operations and of the statistics, which the
/// filters on them name: the crate, whichever file they are in.
pub(super) const LOG_TARGET: &str = "oxia_ds_db";

/// The offset of no log entry: the last applied to a database that applied
/// none, as Go's `wal.InvalidOffset`. It is also the version id of the records
/// that the database writes for itself.
pub const INVALID_OFFSET: i64 = -1;

/// The key of the offset of the last log entry that the database applied.
pub(crate) const COMMIT_OFFSET_KEY: &[u8] = b"__oxia/commit-offset";

/// The key of the version id of the last put that the database applied.
pub(crate) const LAST_VERSION_ID_KEY: &[u8] = b"__oxia/last-version-id";

/// The key of the database's checksum, which chains the batches that applied
/// writes once `FEATURE_DB_CHECKSUM` is enabled.
pub(crate) const CHECKSUM_KEY: &[u8] = b"__oxia/checksum";

/// The start of the keys of the features that the shard enabled: each ends
/// with the number of its feature, in 10 digits.
pub(crate) const FEATURE_FLAG_PREFIX: &[u8] = b"__oxia/features/";

/// A range deletion with more records than this deletes them with one range
/// deletion, rather than one deletion each.
pub(crate) const DELETE_RANGE_THRESHOLD: usize = 100;

/// The start of the keys whose records a range scan returns as they are
/// stored: the notification batches, which are not entries. Without the slash
/// that ends the keys of the batches, as Go's range scan matches them.
pub(super) const SCANNED_AS_STORED_PREFIX: &[u8] = b"__oxia/notifications";

/// What a database shares with its readers: its store, and what they need of
/// its changes.
///
/// The [`Db`](super::Db) alone changes it, and sets each field once the store
/// has the change: a read that runs while a change waits on the store sees the
/// records as they were before it. The fields are cells, as the database is
/// used from one thread, and nothing holds a borrow of them across a wait.
#[derive(Debug)]
pub(crate) struct Inner<F: Fs> {
    pub(crate) kv: Kv<F>,
    pub(crate) namespace: String,
    pub(crate) shard: i64,
    /// The offset of the last entry applied, or [`INVALID_OFFSET`]: the next
    /// one is at the offset after it.
    pub(super) applied_offset: Cell<i64>,
    /// The features enabled.
    pub(crate) features: Cell<Features>,
    /// The term recorded last, once the store made it durable.
    pub(crate) term: RefCell<Term>,
    /// The tracker of the notification batches: the writes give it the batches
    /// they commit, and it ends the readers when it drops, with the database.
    pub(crate) notifications_tracker: Tracker,
    /// The waiters of the sequences: the writes give them the keys they commit,
    /// and they end when it drops, with the database. Each waiter borrows them,
    /// from the task that waits on it, until it drops.
    pub(super) sequence_waiters: SequenceWaiters,
    /// The reads of the clients in progress, which the database ends as it closes, if they last
    /// longer than `close_grace`. Each has its place there until it is dropped.
    pub(super) in_progress: InProgress<F>,
    pub(super) close_grace: Duration,
    /// The reads of the database, as Go's `readOpsTotal`: the gets, the lists, the
    /// range scans, and the records that the iterators of a prefix read. The
    /// readers count them.
    pub(super) read_ops_total: Cell<u64>,
    /// The operations of the writes applied, as Go's `writeOpsTotal`.
    pub(super) write_ops_total: Cell<u64>,
    /// The deferred filter of a split child that still holds records outside
    /// its hash range: its reads and its own writes skip them. The split sets
    /// it, and each of its steps replaces it. A read takes it before it reads
    /// the store, and keeps it.
    pub(crate) deferred_split_filter: RefCell<Option<Rc<DeferredSplitFilter>>>,
    /// The notification batches that a split child inherited, or none. The split
    /// sets them, and the writes that close them replace them; the readers of the
    /// notifications take a copy.
    pub(crate) inherited_notifications: RefCell<InheritedNotifications>,
    pub(super) metrics: Metrics,
}

impl<F: Fs> Inner<F> {
    /// Its store. The rest is dropped, which ends the readers of its notifications and the waiters
    /// of its sequences.
    pub(super) fn into_kv(self) -> Kv<F> {
        self.kv
    }

    /// The statistics of the shard, as Go's `Stats`. It doesn't fail, as Go's, whose size Pebble
    /// tracks in memory: a size that the walk of the files can't read is 0.
    pub(super) async fn stats(&self) -> Stats {
        let db_size_bytes = self.kv.disk_usage().await.unwrap_or_else(|error| {
            tracing::warn!(
                target: LOG_TARGET,
                shard = self.shard, %error, "Failed to read the size of the database"
            );
            0
        });
        Stats {
            db_size_bytes,
            read_ops_total: self.read_ops_total.get(),
            write_ops_total: self.write_ops_total.get(),
            split_filter_pending: self.deferred_split_filter.borrow().is_some(),
        }
    }

    /// Enables `feature`, for the writes from now on, without recording it.
    pub(crate) fn enable_feature(&self, feature: Feature) {
        let mut features = self.features.get();
        features.insert(feature);
        self.features.set(features);
    }
}
