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

/// How a [`Wal`] writes its segments, as the `FactoryOptions` of the Go log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Options {
    /// The size of a segment file, in bytes.
    pub segment_size: u32,
    /// Whether [`Wal::sync`] syncs the entries to the disk. Without it, they
    /// count as synced once they are written to the segment, as
    /// `storage.wal.sync` off does in Go.
    pub sync_data: bool,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            segment_size: 64 * 1024 * 1024,
            sync_data: true,
        }
    }
}

#[cfg(test)]
mod tests;
