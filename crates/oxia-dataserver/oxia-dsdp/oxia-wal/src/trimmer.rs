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

use std::cell::RefCell;
use std::io;
use std::rc::Rc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use buffa::Message;
use fanwal::{Commit, Log};
use oxia_proto::replication::LogEntry;
use oxia_rt::Runtime;

use crate::metrics::Metrics;

/// How long the entries stay in the log by default, as `DefaultRetention` in
/// Go.
pub const DEFAULT_RETENTION: Duration = Duration::from_secs(60 * 60);

/// What the trimming of a log asks of its shard, as `CommitOffsetProvider` in
/// Go.
pub trait CommitOffsetProvider {
    /// The offset up to which the entries are committed: the trimming never
    /// removes one after it, which a follower may still need. Opening the
    /// log asks it too: a damaged record after it is one that a crash cut
    /// short, and is discarded.
    fn commit_offset(&self) -> i64;

    /// Makes durable the entries applied to the database, which keeps no log
    /// of its own: after a crash, it applies the entries after its last flush
    /// again, from the log. The trimming flushes it before it removes their
    /// segments.
    fn flush_database(&self) -> impl Future<Output = Result<(), Box<dyn std::error::Error>>>;
}

impl<P: CommitOffsetProvider + ?Sized> CommitOffsetProvider for Rc<P> {
    fn commit_offset(&self) -> i64 {
        (**self).commit_offset()
    }

    fn flush_database(&self) -> impl Future<Output = Result<(), Box<dyn std::error::Error>>> {
        (**self).flush_database()
    }
}

/// How a log is trimmed, as the trimming options of the Go log's
/// `FactoryOptions`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TrimmerOptions {
    /// How long an entry stays in the log, from its timestamp. Zero is
    /// [`DEFAULT_RETENTION`].
    pub retention: Duration,
}

impl Default for TrimmerOptions {
    fn default() -> Self {
        TrimmerOptions {
            retention: DEFAULT_RETENTION,
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct LogSlot(Rc<RefCell<Option<Log>>>);

impl LogSlot {
    pub(crate) fn set(&self, log: Log) {
        *self.0.borrow_mut() = Some(log);
    }

    pub(crate) fn clear(&self) {
        drop(self.0.borrow_mut().take());
    }

    fn log(&self) -> Option<Log> {
        self.0.borrow().clone()
    }
}

pub(crate) struct Trimming<P> {
    provider: P,
    retention: Duration,
    runtime: Runtime,
    slot: LogSlot,
    metrics: Option<Rc<Metrics>>,
}

impl<P: CommitOffsetProvider> Trimming<P> {
    pub(crate) fn new(provider: P, runtime: Runtime, options: TrimmerOptions) -> Self {
        let retention = if options.retention.is_zero() {
            DEFAULT_RETENTION
        } else {
            options.retention
        };
        Trimming {
            provider,
            retention,
            runtime,
            slot: LogSlot::default(),
            metrics: None,
        }
    }

    pub(crate) fn slot(&self) -> LogSlot {
        self.slot.clone()
    }

    pub(crate) fn set_metrics(&mut self, metrics: Rc<Metrics>) {
        self.metrics = Some(metrics);
    }

    async fn trim_offset(
        &self,
        log: &Log,
        commit: u64,
        now: SystemTime,
    ) -> io::Result<Option<u64>> {
        let first = log.first_offset();
        if log.head() <= first {
            return Ok(None);
        }
        let last = commit.min(log.head() - 1);
        if last < first {
            return Ok(None);
        }
        let now = now.duration_since(UNIX_EPOCH).unwrap_or_default();
        let cutoff = i128::try_from(now.as_millis()).unwrap_or(i128::MAX)
            - i128::try_from(self.retention.as_millis()).unwrap_or(i128::MAX);
        if cutoff < timestamp(log, first).await? {
            return Ok(None);
        }
        let (mut low, mut high) = (first, last);
        while low < high {
            let middle = low + (high - low).div_ceil(2);
            if cutoff < timestamp(log, middle).await? {
                high = middle - 1;
            } else {
                low = middle;
            }
        }
        Ok(low.checked_sub(1))
    }
}

impl<P: CommitOffsetProvider> Commit for Trimming<P> {
    async fn commit_offset(&self) -> Option<u64> {
        let commit = u64::try_from(self.provider.commit_offset()).ok()?;
        let Some(log) = self.slot.log() else {
            return Some(commit);
        };
        match self
            .trim_offset(&log, commit, self.runtime.system_time())
            .await
        {
            Ok(offset) => offset,
            Err(error) => {
                tracing::error!(%error, "Failed to trim the wal");
                None
            }
        }
    }

    async fn before_trim(&self, _offset: u64) -> io::Result<()> {
        self.provider
            .flush_database()
            .await
            .map_err(|error| io::Error::other(format!("failed to flush the database: {error}")))?;
        self.metrics
            .iter()
            .for_each(|metrics| metrics.trim_ops.inc());
        Ok(())
    }
}

async fn timestamp(log: &Log, offset: u64) -> io::Result<i128> {
    let mut cursor = log.cursor(offset).map_err(io::Error::other)?;
    let next = cursor.next().await.map_err(io::Error::other)?;
    let entry = next.ok_or_else(|| io::Error::other("the wal is closed"))?;
    let entry = LogEntry::decode_from_slice(&entry).map_err(io::Error::other)?;
    Ok(i128::from(entry.timestamp))
}

#[cfg(test)]
#[path = "test/trimmer.rs"]
pub(crate) mod tests;
