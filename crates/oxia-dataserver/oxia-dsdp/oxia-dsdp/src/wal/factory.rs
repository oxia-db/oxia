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

//! Where the logs of a data slot are, and how they open.

use std::cell::RefCell;
use std::fmt;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use fanwal::{Buffer, CommitWatch, Format, Log};
use oxia_key::validation::validate_namespace;
use oxia_metrics::{labels_for_shard, meter_provider};

use super::hooks::{FlushDatabase, ShardHooks};
use super::shard_wal::ShardWal;
use crate::error::WalError;

/// The size of a segment of a log, as Go's default.
pub const DEFAULT_SEGMENT_SIZE: u64 = 64 * 1024 * 1024;

/// The format of the logs: the Go WAL's, so that every shard can go back to the
/// Go server. fanwal's own, [`Format::V2`], is an opt-in for later.
const WAL_FORMAT: Format = Format::V1;

/// The size of a V1 record's header: an entry takes it on top of its bytes.
const V1_HEADER_SIZE: u64 = 12;

/// The size of a block of a V2 segment, and of the header of each of its
/// fragments: an entry takes one per block it spans.
const V2_BLOCK_SIZE: u64 = 32 * 1024;
const V2_FRAGMENT_HEADER_SIZE: u64 = 7;

/// What an entry takes beyond its fragments in a V2 segment, with room to
/// spare: the header of its batch, and its length. A V1 record takes 12 bytes.
const V2_ENTRY_OVERHEAD: u64 = 128;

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

/// Opens the logs of the shards of a data slot, which cache their entries in
/// the slot's [`Buffer`].
pub struct WalFactory {
    options: WalOptions,
    buffer: Buffer,
}

impl fmt::Debug for WalFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WalFactory")
            .field("options", &self.options)
            .finish_non_exhaustive()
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

impl WalFactory {
    /// A factory of the logs in `options.base_dir`, which cache their entries
    /// in `buffer`, the data slot's.
    #[must_use]
    pub fn new(options: WalOptions, buffer: Buffer) -> Self {
        WalFactory { options, buffer }
    }

    /// The directory of the log of `shard` of `namespace`.
    ///
    /// # Errors
    ///
    /// [`WalError::InvalidNamespace`]: `namespace` can't name a directory.
    pub fn dir(&self, namespace: &str, shard: i64) -> Result<PathBuf, WalError> {
        validate_namespace(namespace).map_err(|source| WalError::InvalidNamespace { source })?;
        Ok(self
            .options
            .base_dir
            .join(namespace)
            .join(format!("shard-{shard}")))
    }

    /// Removes the log of `shard` of `namespace`, which no handle holds, if it
    /// is there.
    ///
    /// # Errors
    ///
    /// [`WalError::InvalidNamespace`], or the file system failed.
    pub async fn remove(&self, namespace: &str, shard: i64) -> Result<(), WalError> {
        Ok(fanwal::remove(self.dir(namespace, shard)?).await?)
    }

    /// Opens the log of `shard` of `namespace`, or creates it at `start`, and
    /// recovers it: a damaged tail past `start.commit_offset`, which a crash
    /// cut short, is discarded. A log that ends before `start.next_offset`, as
    /// one whose entries a snapshot replaced, starts over there. `flush` makes
    /// the database durable before the log trims its entries.
    pub(crate) async fn open<D>(
        &self,
        namespace: &str,
        shard: i64,
        start: LogStart,
        flush: D,
    ) -> Result<ShardWal, WalError>
    where
        D: FlushDatabase + Clone + 'static,
    {
        let dir = self.dir(namespace, shard)?;
        let committed = u64::try_from(start.commit_offset).ok();
        let next_offset = u64::try_from(start.next_offset).unwrap_or(0);
        let applied = CommitWatch::new(committed);
        let quorum = CommitWatch::new(committed);
        let failure = Rc::new(RefCell::new(None));
        let hooks = ShardHooks {
            namespace: namespace.to_owned(),
            shard,
            flush,
            failure: Rc::clone(&failure),
        };
        let open = |hooks| {
            self.open_log(
                &dir,
                namespace,
                shard,
                &applied,
                &quorum,
                next_offset,
                start.previous_crc,
                hooks,
            )
        };
        let mut log = open(hooks.clone()).await?;
        if log.head() < next_offset {
            tracing::info!(
                namespace,
                shard,
                head = log.head(),
                next_offset,
                "The wal ends before the database: starting it over"
            );
            log.delete().await?;
            log = open(hooks).await?;
        }
        Ok(ShardWal::new(
            log,
            applied,
            quorum,
            failure,
            self.max_entry_size(),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_log<D: FlushDatabase + 'static>(
        &self,
        dir: &Path,
        namespace: &str,
        shard: i64,
        applied: &CommitWatch,
        quorum: &CommitWatch,
        next_offset: u64,
        previous_crc: Option<u32>,
        hooks: ShardHooks<D>,
    ) -> Result<Log, fanwal::Error> {
        let mut builder = Log::builder(dir)
            .format(WAL_FORMAT)
            .segment_size(self.options.segment_size)
            .buffer(&self.buffer)
            .commit_watch(applied)
            .quorum_commit_watch(quorum)
            .initial_offset(next_offset)
            .hooks(hooks)
            .meter_provider(meter_provider())
            .metric_attributes(&labels_for_shard(namespace, shard));
        if let Some(crc) = previous_crc {
            builder = builder.initial_crc(crc);
        }
        builder.open().await
    }

    /// The size of the largest entry, encoded, that a log appends: in V1, a
    /// segment less the record's header; in V2, less the framing of its
    /// fragments and of its batch.
    fn max_entry_size(&self) -> usize {
        let size = self.options.segment_size;
        if WAL_FORMAT == Format::V1 {
            return usize::try_from(size - V1_HEADER_SIZE).unwrap_or(usize::MAX);
        }
        let blocks = size.div_ceil(V2_BLOCK_SIZE) + 1;
        let framing = blocks * V2_FRAGMENT_HEADER_SIZE + V2_ENTRY_OVERHEAD;
        usize::try_from(size.saturating_sub(framing)).unwrap_or(usize::MAX)
    }
}
