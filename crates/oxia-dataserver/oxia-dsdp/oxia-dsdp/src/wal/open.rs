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

use fanwal::{Buffer, CommitWatch, Format, Log};
use oxia_key::validation::validate_namespace;
use oxia_metrics::{labels_for_shard, meter_provider};

use super::hooks::ShardHooks;
use super::log::set_applied;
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

/// The bytes of applied entries that a log keeps after a segment before it
/// trims it. The database keeps no log of its own (`use_wal: false`), and its
/// applied writes are durable only once a memtable is written out: roble holds
/// at most its memtable budget unflushed, 4 MiB by default, every memtable
/// counted. Eight times that covers what fanwal leaves out of the count (the
/// end of a segment, up to a 32 KiB block and a record) and entries whose
/// writes to the database are smaller than their record, as a put that its
/// version check rejects.
pub(crate) const RETAIN_SIZE: u64 = 32 << 20;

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

/// Where a log opens: the entries that the shard's database holds, and the
/// entry that a log created now starts with.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LogStart {
    /// The offset of the last entry that the database applied, which a quorum
    /// committed, or [`INVALID_OFFSET`](super::INVALID_OFFSET).
    pub(crate) commit_offset: i64,
    /// The offset of the first entry of a new log: a log that ends before it
    /// starts over there.
    pub(crate) next_offset: i64,
    /// The CRC that the first entry of a new log chains from, as the leader
    /// sends it after a snapshot; 0 without one.
    pub(crate) previous_crc: Option<u32>,
}

impl LogStart {
    /// The start of a log whose database applied the entries up to
    /// `commit_offset`.
    pub(crate) fn after(commit_offset: i64) -> Self {
        LogStart {
            commit_offset,
            next_offset: commit_offset + 1,
            previous_crc: None,
        }
    }
}

/// The directory of the log of `shard` of `namespace`:
/// `<base_dir>/<namespace>/shard-<shard>`, as in Go.
///
/// # Errors
///
/// [`WalError::InvalidNamespace`]: `namespace` can't name a directory.
pub fn shard_dir(options: &WalOptions, namespace: &str, shard: i64) -> Result<PathBuf, WalError> {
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
pub async fn remove(options: &WalOptions, namespace: &str, shard: i64) -> Result<(), WalError> {
    Ok(fanwal::remove(shard_dir(options, namespace, shard)?).await?)
}

/// Opens the log of the shard of `hooks`, or creates it at `start`, and
/// recovers it: a damaged tail past `start.commit_offset`, which a crash cut
/// short, is discarded. A log that ends before `start.next_offset`, as one
/// whose entries a snapshot replaced, starts over there. The log caches its
/// entries in `buffer`, the data slot's. It trims the entries up to `applied`,
/// and never drops those up to `quorum`; the shard sets both, from
/// `start.commit_offset` on.
///
/// # Errors
///
/// [`WalError::InvalidNamespace`], and the failures of the log.
pub(crate) async fn open(
    options: &WalOptions,
    buffer: &Buffer,
    hooks: ShardHooks,
    start: LogStart,
    applied: &CommitWatch,
    quorum: &CommitWatch,
) -> Result<Log, WalError> {
    let (namespace, shard) = (hooks.namespace().to_owned(), hooks.shard());
    let dir = shard_dir(options, &namespace, shard)?;
    set_applied(applied, quorum, start.commit_offset);
    let next_offset = u64::try_from(start.next_offset).unwrap_or(0);
    let builder = || {
        let builder = Log::builder(&dir)
            .format(WAL_FORMAT)
            .segment_size(options.segment_size)
            .buffer(buffer)
            .retain_size(RETAIN_SIZE)
            .commit_watch(applied)
            .quorum_commit_watch(quorum)
            .initial_offset(next_offset)
            .meter_provider(meter_provider())
            .metric_attributes(&labels_for_shard(&namespace, shard));
        match start.previous_crc {
            Some(crc) => builder.initial_crc(crc),
            None => builder,
        }
    };
    let mut log = builder().hooks(hooks.clone()).open().await?;
    if log.head() < next_offset {
        tracing::info!(
            namespace,
            shard,
            head = log.head(),
            next_offset,
            "The wal ends before the database: starting it over"
        );
        log.delete().await?;
        log = builder().hooks(hooks).open().await?;
    }
    Ok(log)
}

/// The size of the largest entry, encoded, that a log appends: a segment less
/// what the entry takes beyond its bytes.
#[must_use]
pub fn max_entry_size(options: &WalOptions) -> usize {
    let size = options.segment_size - ENTRY_OVERHEAD;
    usize::try_from(size).unwrap_or(usize::MAX)
}
