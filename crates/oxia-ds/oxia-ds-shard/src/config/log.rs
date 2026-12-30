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

//! Where the logs of the shards are, and how long they keep their entries.

use std::path::PathBuf;
use std::time::Duration;

/// The size of a segment of a log, as Go's default.
pub const DEFAULT_SEGMENT_SIZE: u64 = 64 * 1024 * 1024;

/// How long a log keeps its entries, as Go's default.
const DEFAULT_RETENTION: Duration = Duration::from_secs(60 * 60);

/// Where the logs of the shards are, the size of their segments, and how long they keep their
/// entries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogConfig {
    /// The directory of the logs: a shard's log is in
    /// `<base_dir>/<namespace>/shard-<shard>`, as in Go.
    pub base_dir: PathBuf,
    /// The size of a segment file: whole blocks of 32 KiB, at least 64 KiB.
    pub segment_size: u64,
    /// How long an entry stays in a log, from the time that its leader gave it: a member that is
    /// further behind gets a snapshot of the whole database.
    pub retention: Duration,
}

impl Default for LogConfig {
    fn default() -> Self {
        LogConfig {
            base_dir: PathBuf::from("data/wal"),
            segment_size: DEFAULT_SEGMENT_SIZE,
            retention: DEFAULT_RETENTION,
        }
    }
}
