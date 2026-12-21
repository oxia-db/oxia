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

use std::rc::Rc;
use std::time::{Duration, UNIX_EPOCH};

use buffa::Message;
use oxia_proto::replication::LogEntry;
use oxia_rt::{JoinHandle, Runtime};
use roble::Fs;
use tokio::sync::Notify;

use super::{INVALID_OFFSET, Wal, WalError};

/// How long the entries stay in the log by default, as `DefaultRetention` in
/// Go.
pub const DEFAULT_RETENTION: Duration = Duration::from_secs(60 * 60);

/// How often the trimming runs by default, as `DefaultCheckInterval` in Go.
pub const DEFAULT_CHECK_INTERVAL: Duration = Duration::from_secs(10 * 60);

/// What the trimming of a log asks of its shard, as `CommitOffsetProvider` in
/// Go.
pub trait CommitOffsetProvider {
    /// The offset up to which the entries are committed: the trimming never
    /// removes one after it, which a follower may still need.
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

/// How a [`Trimmer`] trims its log, as the trimming options of the Go log's
/// `FactoryOptions`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TrimmerOptions {
    /// How long an entry stays in the log, from its timestamp. Zero is
    /// [`DEFAULT_RETENTION`].
    pub retention: Duration,
    /// How long the trimmer waits between two trimmings. Zero is
    /// [`DEFAULT_CHECK_INTERVAL`].
    pub check_interval: Duration,
}

impl Default for TrimmerOptions {
    fn default() -> Self {
        TrimmerOptions {
            retention: DEFAULT_RETENTION,
            check_interval: DEFAULT_CHECK_INTERVAL,
        }
    }
}

/// Removes the entries of a [`Wal`] that are older than the retention, as
/// `trimmer.go` does in Go: every check interval, it finds the last entry
/// whose timestamp is past the retention, at most the commit offset, makes it
/// the first entry of the log, and removes the segments before the one that
/// holds it, after flushing the database.
///
/// It runs as a task of the shard's thread, until [`close`](Self::close),
/// which the owner of the log calls before it closes the log.
#[derive(Debug)]
pub struct Trimmer {
    stop: Rc<Notify>,
    task: JoinHandle<()>,
}

impl Trimmer {
    /// Starts trimming `wal`.
    pub fn start<F, P>(
        wal: Rc<Wal<F>>,
        provider: P,
        runtime: Runtime,
        options: TrimmerOptions,
    ) -> Self
    where
        F: Fs + 'static,
        P: CommitOffsetProvider + 'static,
    {
        let check_interval = if options.check_interval.is_zero() {
            DEFAULT_CHECK_INTERVAL
        } else {
            options.check_interval
        };
        let stop = Rc::new(Notify::new());
        let trimming = Trimming::new(wal, provider, runtime.clone(), options.retention);
        let task = runtime.clone().spawn({
            let stop = stop.clone();
            async move {
                while runtime
                    .timeout(check_interval, stop.notified())
                    .await
                    .is_err()
                {
                    if let Err(error) = trimming.trim().await {
                        tracing::error!(
                            wal_path = %trimming.wal.path().display(),
                            %error,
                            "Failed to trim the wal"
                        );
                    }
                }
            }
        });
        Trimmer { stop, task }
    }

    /// Stops the trimming, and waits for the one in progress to end.
    pub async fn close(self) {
        self.stop.notify_one();
        self.task.await;
    }
}

pub(super) struct Trimming<F: Fs, P> {
    wal: Rc<Wal<F>>,
    provider: P,
    runtime: Runtime,
    retention: Duration,
}

impl<F: Fs, P: CommitOffsetProvider> Trimming<F, P> {
    pub(super) fn new(wal: Rc<Wal<F>>, provider: P, runtime: Runtime, retention: Duration) -> Self {
        let retention = if retention.is_zero() {
            DEFAULT_RETENTION
        } else {
            retention
        };
        Trimming {
            wal,
            provider,
            runtime,
            retention,
        }
    }

    pub(super) async fn trim(&self) -> Result<(), WalError> {
        let generation = self.wal.generation();
        let last = self.wal.last_offset();
        if last == INVALID_OFFSET {
            return Ok(());
        }
        let now = self
            .runtime
            .system_time()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let cutoff = i128::try_from(now.as_millis()).unwrap_or(i128::MAX)
            - i128::try_from(self.retention.as_millis()).unwrap_or(i128::MAX);

        let mut buf = Vec::new();
        let first = self.wal.first_offset();
        if cutoff < self.timestamp(first, &mut buf).await? {
            return Ok(());
        }
        let trim_offset = self
            .binary_search(first, last, cutoff, &mut buf)
            .await?
            .min(self.provider.commit_offset());
        self.wal
            .trim(trim_offset, generation, async || {
                self.provider
                    .flush_database()
                    .await
                    .map_err(|source| WalError::FlushDatabase { source })
            })
            .await
    }

    async fn binary_search(
        &self,
        mut first: i64,
        mut last: i64,
        cutoff: i128,
        buf: &mut Vec<u8>,
    ) -> Result<i64, WalError> {
        while first < last {
            let middle = (first + last) / 2 + (first + last) % 2;
            if cutoff < self.timestamp(middle, buf).await? {
                last = middle - 1;
            } else {
                first = middle;
            }
        }
        Ok(first)
    }

    async fn timestamp(&self, offset: i64, buf: &mut Vec<u8>) -> Result<i128, WalError> {
        let mut reader = self.wal.reader(offset - 1)?;
        let record = reader.read_next(buf).await?;
        let entry = LogEntry::decode_from_slice(record.payload)
            .map_err(|source| WalError::Decode { offset, source })?;
        Ok(i128::from(entry.timestamp))
    }
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "test/trimmer.rs"]
pub mod tests;
