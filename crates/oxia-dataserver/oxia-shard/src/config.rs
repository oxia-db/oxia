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

//! What the director of a data slot is made from, with where the logs of its shards are.

use std::path::PathBuf;
use std::rc::Rc;
use std::time::Duration;

use fanwal::Buffer;
use oxia_db::Factory;
use roble::Fs;

use crate::LeaderCount;

/// What a [`Director`](crate::Director) is made from, which its shards run with.
#[derive(Debug)]
pub struct DirectorConfig<F: Fs, R> {
    /// Runs the tasks of the shards, on the thread of their slot.
    /// Opens the databases of the shards.
    pub databases: Rc<Factory<F>>,
    /// Where the logs of the shards are, and the size of their segments.
    pub log_config: LogConfig,
    /// The cache of the entries of the logs, one for the slot.
    pub log_buffer: Buffer,
    /// The calls of the leaders to their followers.
    pub replication_provider: Rc<R>,
    /// How often a leader has the members of its shard record the checksums of their databases,
    /// or none if it doesn't.
    pub checksum_interval: Option<Duration>,
    /// Counts the shards that lead, for whoever has a clone of it.
    pub leaders: LeaderCount,
}

/// The size of a segment of a log, as Go's default.
pub const DEFAULT_SEGMENT_SIZE: u64 = 64 * 1024 * 1024;

/// Where the logs of the shards are, and the size of their segments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogConfig {
    /// The directory of the logs: a shard's log is in
    /// `<base_dir>/<namespace>/shard-<shard>`, as in Go.
    pub base_dir: PathBuf,
    /// The size of a segment file: whole blocks of 32 KiB, at least 64 KiB.
    pub segment_size: u64,
}

impl Default for LogConfig {
    fn default() -> Self {
        LogConfig {
            base_dir: PathBuf::from("data/wal"),
            segment_size: DEFAULT_SEGMENT_SIZE,
        }
    }
}
