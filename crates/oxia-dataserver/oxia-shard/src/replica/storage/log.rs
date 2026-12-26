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

//! The log of a shard: where it is, how it opens, what the shard does when things happen to
//! it, and how it goes.

use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;

use fanwal::{Buffer, Format, Hooks, Log, Recovery};
use oxia_key::validation::validate_namespace;
use oxia_metrics::{labels_for_shard, meter_provider};
use roble::Fs;

use super::Offsets;
use crate::error::ShardError;
use crate::shard::ShardEnv;

/// The size of a segment of a log, as Go's default.
pub const DEFAULT_SEGMENT_SIZE: u64 = 64 * 1024 * 1024;

/// The format of the logs: the Go WAL's, so that every shard can go back to the
/// Go server. fanwal's own, [`Format::V2`], is an opt-in for later: its entries take more
/// room in a segment, which the quorum counts in the size of the largest.
const LOG_FORMAT: Format = Format::V1;

/// Where the logs of the shards are, and the size of their segments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogOptions {
    /// The directory of the logs: a shard's log is in
    /// `<base_dir>/<namespace>/shard-<shard>`, as in Go.
    pub base_dir: PathBuf,
    /// The size of a segment file: whole blocks of 32 KiB, at least 64 KiB.
    pub segment_size: u64,
}

impl Default for LogOptions {
    fn default() -> Self {
        LogOptions {
            base_dir: PathBuf::from("data/wal"),
            segment_size: DEFAULT_SEGMENT_SIZE,
        }
    }
}

/// The directory of the log of `shard` of `namespace`:
/// `<base_dir>/<namespace>/shard-<shard>`, as in Go.
///
/// # Errors
///
/// [`ShardError::InvalidNamespace`]: `namespace` can't name a directory.
fn shard_dir(options: &LogOptions, namespace: &str, shard: i64) -> Result<PathBuf, ShardError> {
    validate_namespace(namespace)?;
    Ok(options
        .base_dir
        .join(namespace)
        .join(format!("shard-{shard}")))
}

/// Opens the log of the shard of `hooks`, or creates it, and recovers it: a damaged
/// tail past the commit offset of `offsets`, which a crash cut short, is discarded. A
/// log that ends before the applied offset, as one whose entries a snapshot replaced,
/// starts over after it. The log caches its entries in `buffer`, the data slot's, and
/// reads `offsets` as they move: it trims the entries applied, and never drops one
/// that is committed.
///
/// # Errors
///
/// [`ShardError::InvalidNamespace`], and the failures of the log.
pub(crate) async fn open(
    options: &LogOptions,
    buffer: &Buffer,
    hooks: ShardHooks,
    offsets: &Offsets,
) -> Result<Log, ShardError> {
    let (namespace, shard) = (hooks.namespace().to_owned(), hooks.shard());
    let next_offset = u64::try_from(offsets.applied_offset() + 1).unwrap_or(0);
    let log = Log::builder(shard_dir(options, &namespace, shard)?)
        .format(LOG_FORMAT)
        .segment_size(options.segment_size)
        .buffer(buffer)
        .commit_watch(&offsets.applied)
        .quorum_commit_watch(&offsets.commit)
        .initial_offset(next_offset)
        .meter_provider(meter_provider())
        .metric_attributes(&labels_for_shard(&namespace, shard))
        .hooks(hooks)
        .open()
        .await?;
    if log.head() < next_offset {
        tracing::info!(
            namespace,
            shard,
            head = log.head(),
            next_offset,
            "The wal ends before the database: starting it over"
        );
        log.reset(next_offset, 0).await?;
    }
    Ok(log)
}

/// Removes `log`, of the shard of `env`, and its files. One that failed may not delete
/// itself: its directory goes all the same.
///
/// # Errors
///
/// The file system failed.
pub(crate) async fn delete_log<F: Fs, R>(env: &ShardEnv<F, R>, log: Log) -> Result<(), ShardError> {
    if log.delete().await.is_ok() {
        return Ok(());
    }
    let dir = shard_dir(&env.config.log_options, &env.namespace, env.shard)?;
    Ok(fanwal::remove(dir).await?)
}

/// Makes durable what the database applied, before the log trims the entries:
/// the database keeps no log of its own (`use_wal: false`), and a crash loses
/// what its memtables hold, which it applies again from the log.
pub(crate) type FlushDatabase = Rc<dyn Fn() -> Pin<Box<dyn Future<Output = io::Result<()>>>>>;

/// The hooks of the log of a shard: they flush the database before a trim,
/// and log what happens to the log.
#[derive(Clone)]
pub(crate) struct ShardHooks {
    namespace: String,
    shard: i64,
    flush: FlushDatabase,
}

impl ShardHooks {
    /// The hooks of the log of `shard` of `namespace`, which flush the
    /// database with `flush` before a trim.
    pub(crate) fn new(namespace: &str, shard: i64, flush: FlushDatabase) -> Self {
        ShardHooks {
            namespace: namespace.to_owned(),
            shard,
            flush,
        }
    }

    pub(crate) fn namespace(&self) -> &str {
        &self.namespace
    }

    pub(crate) fn shard(&self) -> i64 {
        self.shard
    }
}

impl Hooks for ShardHooks {
    /// A trim waits for the flush, and a failed flush skips it: fanwal tries
    /// again on the next seal or move of the applied offset.
    async fn before_trim(&self, offset: u64) -> io::Result<()> {
        (self.flush)().await.inspect_err(|error| {
            tracing::warn!(
                namespace = self.namespace,
                shard = self.shard,
                offset,
                %error,
                "Failed to flush the database before trimming the wal"
            );
        })
    }

    async fn on_recover(&self, recovery: Recovery) {
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            head = recovery.head,
            dropped_bytes = recovery.dropped_bytes,
            created = recovery.created,
            "Opened the wal"
        );
    }

    async fn on_disk_full(&self) {
        tracing::warn!(
            namespace = self.namespace,
            shard = self.shard,
            "The disk has no room for the next segment of the wal"
        );
    }

    async fn on_write_error(&self, error: Arc<io::Error>) {
        tracing::warn!(
            namespace = self.namespace,
            shard = self.shard,
            %error,
            "A write of the wal failed: it fails the writes until the disk recovers"
        );
    }

    async fn on_failed(&self, error: Arc<io::Error>) {
        tracing::error!(
            namespace = self.namespace,
            shard = self.shard,
            %error,
            "The wal stopped for good: the shard fails its writes until the server restarts"
        );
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
#[path = "../../test/replica/storage/log.rs"]
pub mod tests;
