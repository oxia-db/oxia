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

//! The logs of the shards.

use std::path::PathBuf;

use oxia_yaml::Duration;
use oxia_yaml::{fill_unset, null_as_default};
use serde::Deserialize;

#[cfg(test)]
#[path = "../test/storage/wal.rs"]
mod tests;

/// The default of [`WalConfig::cache_size_bytes`].
pub const DEFAULT_WAL_CACHE_SIZE_BYTES: usize = 256 * 1024 * 1024;

/// How long a log keeps its entries by default, as in Go.
const DEFAULT_RETENTION: Duration = Duration::from_secs(60 * 60);

/// The logs of the shards, as Go's `WALOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct WalConfig {
    /// The directory of the logs.
    #[serde(deserialize_with = "null_as_default")]
    pub dir: PathBuf,
    /// Whether a write waits for the disk, as Go's. Ignored, with a warning:
    /// every write of a log waits for the disk.
    pub sync: Option<bool>,
    /// How long a log keeps its entries, as Go's. Ignored, with a warning: a
    /// log removes the oldest segment once the database applied it, and a
    /// follower further behind gets a snapshot.
    #[serde(deserialize_with = "null_as_default")]
    pub retention: Duration,
    /// The limit, in bytes, of the memory that all the logs of the server cache
    /// their entries in, whatever the data slots: that of fanwal's `Permits`.
    /// Not in Go.
    #[serde(rename = "cacheSizeBytes", deserialize_with = "null_as_default")]
    pub cache_size_bytes: usize,
    /// The size of a segment file, in bytes: whole blocks of 32 KiB, at least 64 KiB. None for the
    /// default of the logs, 64 MiB.
    ///
    /// For tests only: the simulated disk copies a whole segment at each sync, so small ones make a
    /// scenario many times faster. It is no key of the file and no flag, as an entry has to fit in a
    /// segment: a smaller size would refuse writes that the other servers of a shard take.
    #[serde(skip)]
    pub segment_size: Option<u64>,
}

impl WalConfig {
    pub(super) fn merge(&mut self, other: Self) {
        let Self {
            dir,
            sync,
            retention,
            cache_size_bytes,
            segment_size,
        } = other;
        fill_unset(&mut self.dir, dir);
        fill_unset(&mut self.sync, sync);
        fill_unset(&mut self.retention, retention);
        fill_unset(&mut self.cache_size_bytes, cache_size_bytes);
        fill_unset(&mut self.segment_size, segment_size);
    }

    /// Gives the keys that aren't set their default, as Go's `WithDefault`.
    pub(super) fn fill_defaults(&mut self) {
        if self.dir.as_os_str().is_empty() {
            self.dir = PathBuf::from("./data/wal");
        }
        self.sync = Some(self.is_sync_enabled());
        if self.retention == Duration::ZERO {
            self.retention = DEFAULT_RETENTION;
        }
        if self.cache_size_bytes == 0 {
            self.cache_size_bytes = DEFAULT_WAL_CACHE_SIZE_BYTES;
        }
    }

    /// Whether a write waits for the disk, as Go's `IsSyncEnabled`.
    #[must_use]
    pub fn is_sync_enabled(&self) -> bool {
        self.sync.unwrap_or(true)
    }

    /// Warns of the keys that a Rust data server takes, as Go's, and ignores, when they ask
    /// for another behaviour than its own: every write of a log waits for the disk, and a log
    /// removes its oldest segment once the database applied it.
    pub fn warn_ignored(&self) {
        if self.sync == Some(false) {
            tracing::warn!(
                "storage.wal.sync is ignored: every write of the wal waits for the disk"
            );
        }
        if self.retention != Duration::ZERO && self.retention != DEFAULT_RETENTION {
            tracing::warn!(
                retention = ?self.retention.to_duration(),
                "storage.wal.retention is ignored: the wal removes a segment once it is applied, \
                 and a follower further behind gets a snapshot"
            );
        }
    }
}
