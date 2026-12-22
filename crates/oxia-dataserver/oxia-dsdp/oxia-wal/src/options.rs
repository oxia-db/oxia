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

#[cfg(doc)]
use super::Wal;

/// How a [`Wal`] writes its segments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Options {
    /// The size of a segment file, in bytes, as `SegmentSize` in Go: a whole
    /// number of 32 KiB blocks, at least two, below 4 GiB. Go reads the
    /// segments whatever their size.
    pub segment_size: u32,
    /// Whether an entry counts as synced only once it is on the disk.
    /// Without it, it counts once it is written to its segment, as
    /// `storage.wal.sync` off does in Go.
    pub sync_data: bool,
    /// The memory of the log's cache of the entries, which its readers
    /// share, in bytes: at least two 32 KiB blocks.
    pub memory_limit: usize,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            segment_size: 64 * 1024 * 1024,
            sync_data: true,
            memory_limit: 64 * 1024 * 1024,
        }
    }
}

#[cfg(test)]
#[path = "test/options.rs"]
mod tests;
