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

use oxia_config::Duration;
use oxia_yaml::{fill_unset, null_as_default};
use serde::Deserialize;

use crate::error::DataServerError;

#[cfg(test)]
#[path = "../test/config/wal.rs"]
mod tests;

/// The memory, in MiB, that the logs cache their entries in by default.
pub const DEFAULT_WAL_CACHE_SIZE_MB: i64 = 256;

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
    /// The memory, in MiB, that the logs of the server cache their entries in,
    /// which the data slots share. Not in Go.
    #[serde(rename = "cacheSizeMB", deserialize_with = "null_as_default")]
    pub cache_size_mb: i64,
}

impl WalConfig {
    pub(super) fn merge(&mut self, other: Self) {
        let Self {
            dir,
            sync,
            retention,
            cache_size_mb,
        } = other;
        fill_unset(&mut self.dir, dir);
        fill_unset(&mut self.sync, sync);
        fill_unset(&mut self.retention, retention);
        fill_unset(&mut self.cache_size_mb, cache_size_mb);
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
        if self.cache_size_mb == 0 {
            self.cache_size_mb = DEFAULT_WAL_CACHE_SIZE_MB;
        }
    }

    /// Checks that the cache doesn't have a negative size.
    pub(super) fn validate(&self) -> Result<(), DataServerError> {
        if self.cache_size_mb < 0 {
            return Err(DataServerError::InvalidWalCacheSize {
                cache_size_mb: self.cache_size_mb,
            });
        }
        Ok(())
    }

    /// Whether a write waits for the disk, as Go's `IsSyncEnabled`.
    #[must_use]
    pub fn is_sync_enabled(&self) -> bool {
        self.sync.unwrap_or(true)
    }

    /// Warns of the keys that a Rust data server takes, as Go's, and ignores, when they ask
    /// for another behaviour than its own: every write of a log waits for the disk, and a log
    /// removes its oldest segment once the database applied it.
    pub(crate) fn warn_ignored(&self) {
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
