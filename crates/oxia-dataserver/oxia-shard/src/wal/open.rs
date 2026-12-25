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

//! Where the logs of the shards are, and how they open.

use std::path::PathBuf;

use fanwal::{Buffer, Format, Log};
use oxia_key::validation::validate_namespace;
use oxia_metrics::{labels_for_shard, meter_provider};

use super::Watches;
use super::hooks::ShardHooks;
use crate::error::WalError;

/// The size of a segment of a log, as Go's default.
pub const DEFAULT_SEGMENT_SIZE: u64 = 64 * 1024 * 1024;

/// The format of the logs: the Go WAL's, so that every shard can go back to the
/// Go server. fanwal's own, [`Format::V2`], is an opt-in for later.
const WAL_FORMAT: Format = Format::V1;

/// What an entry takes in a segment beyond its bytes: a V1 record's header.
/// fanwal's V2 frames an entry in fragments of 32 KiB blocks, which take more:
/// turning it on changes this too.
const ENTRY_OVERHEAD: u64 = 12;

/// Where the logs of the shards are, and the size of their segments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalOptions {
    /// The directory of the logs: a shard's log is in
    /// `<base_dir>/<namespace>/shard-<shard>`, as in Go.
    pub base_dir: PathBuf,
    /// The size of a segment file: whole blocks of 32 KiB, at least 64 KiB.
    pub segment_size: u64,
}

impl Default for WalOptions {
    fn default() -> Self {
        WalOptions {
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
/// [`WalError::InvalidNamespace`]: `namespace` can't name a directory.
pub(super) fn shard_dir(
    options: &WalOptions,
    namespace: &str,
    shard: i64,
) -> Result<PathBuf, WalError> {
    validate_namespace(namespace).map_err(|source| WalError::InvalidNamespace { source })?;
    Ok(options
        .base_dir
        .join(namespace)
        .join(format!("shard-{shard}")))
}

/// Removes the log of `shard` of `namespace`, which no handle holds, if it is
/// there.
///
/// # Errors
///
/// [`WalError::InvalidNamespace`], or the file system failed.
pub(crate) async fn remove(
    options: &WalOptions,
    namespace: &str,
    shard: i64,
) -> Result<(), WalError> {
    Ok(fanwal::remove(shard_dir(options, namespace, shard)?).await?)
}

/// Opens the log of the shard of `hooks`, or creates it, and recovers it: a damaged
/// tail past the commit offset of `watches`, which a crash cut short, is discarded. A
/// log that ends before the applied offset, as one whose entries a snapshot replaced,
/// starts over after it. The log caches its entries in `buffer`, the data slot's, and
/// reads `watches` as they move: it trims the entries applied, and never drops one
/// that is committed.
///
/// # Errors
///
/// [`WalError::InvalidNamespace`], and the failures of the log.
pub(crate) async fn open(
    options: &WalOptions,
    buffer: &Buffer,
    hooks: ShardHooks,
    watches: &Watches,
) -> Result<Log, WalError> {
    let (namespace, shard) = (hooks.namespace().to_owned(), hooks.shard());
    let next_offset = u64::try_from(watches.applied_offset() + 1).unwrap_or(0);
    let log = Log::builder(shard_dir(options, &namespace, shard)?)
        .format(WAL_FORMAT)
        .segment_size(options.segment_size)
        .buffer(buffer)
        .commit_watch(&watches.applied)
        .quorum_commit_watch(&watches.commit)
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

/// The size of the largest entry, encoded, that a log appends: a segment less
/// what the entry takes beyond its bytes.
pub(crate) fn max_entry_size(options: &WalOptions) -> usize {
    let size = options.segment_size - ENTRY_OVERHEAD;
    usize::try_from(size).unwrap_or(usize::MAX)
}
