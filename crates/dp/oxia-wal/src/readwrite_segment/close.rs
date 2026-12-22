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

use roble::{Disk, Fs, WriteBuf};

use super::readwrite_segment::ReadWriteSegment;
use crate::WalError;
use crate::file_io::io_error;

impl<F: Fs> ReadWriteSegment<F> {
    /// Writes what the file doesn't have yet, without syncing it, as the Go
    /// segment leaves its mapping's pages to the kernel, then the index file,
    /// and closes the file. That includes the zeroes of a truncation whose
    /// flush failed, so its entries don't come back on the next open.
    pub async fn close(self) -> Result<(), WalError> {
        let path = &self.config.txn_path;
        let mut state = self.state.into_inner();
        if state.write_high > state.end {
            let len = state.tail.len() + (state.write_high - state.end) as usize;
            state.tail.resize(len, 0);
        }
        let mut result = write_and_close(self.disk, state.tail, state.written_end)
            .await
            .map_err(io_error("failed to write segment file", path));
        if !state.index.is_empty() {
            result = result.and(self.config.write_index(&self.fs, &state.index).await);
        }
        result
    }

    /// Closes the segment, and removes its files.
    pub async fn delete(self) -> Result<(), WalError> {
        let fs = self.fs.clone();
        let config = self.config.clone();
        let closed = self.close().await;
        closed.and(config.remove_files(&fs).await)
    }
}

/// Writes `tail` at `position`, if it holds anything, and closes `disk`.
async fn write_and_close<D: Disk>(disk: D, tail: Vec<u8>, position: u32) -> roble::Result<()> {
    let written = if tail.is_empty() {
        Ok(())
    } else {
        let (written, _) = disk
            .write(WriteBuf::new(tail), u64::from(position), Default::default())
            .await;
        written
    };
    let closed = disk.close().await;
    written?;
    closed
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
#[path = "../test/readwrite_segment/close.rs"]
pub mod tests;
