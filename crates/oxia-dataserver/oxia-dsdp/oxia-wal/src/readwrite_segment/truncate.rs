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

use roble::Fs;

use super::readwrite_segment::ReadWriteSegment;
use crate::WalError;

impl<F: Fs> ReadWriteSegment<F> {
    /// Drops the entries after `last_safe_offset`: their records are zeroed
    /// in the file, and the next append chains after the CRC of the record of
    /// `last_safe_offset`. Then flushes. It waits for a flush that runs.
    ///
    /// The caller doesn't append or read while it runs, as Go's log holds its
    /// lock across a truncation: an append that it overlaps would be dropped,
    /// though it returned, and a read could find the zeroed records.
    ///
    /// # Errors
    ///
    /// - [`WalError::OffsetOutOfRange`]: `last_safe_offset` isn't in the segment.
    /// - [`WalError::Record`]: its record is corrupted.
    /// - [`WalError::Io`]: the zeroing or its sync failed. The entries are dropped
    ///   all the same, and the next flush zeroes their records again.
    pub async fn truncate(&self, last_safe_offset: i64) -> Result<(), WalError> {
        let _turn = self.flush_turn().await;
        self.config
            .check_offset(last_safe_offset, self.last_offset())?;
        let mut buf = Vec::new();
        let record = self.read(last_safe_offset, &mut buf).await?;
        let (crc, len) = (record.payload_crc, record.payload.len() as u32);
        let (position, _) = {
            let state = self.state.borrow();
            self.config.span(&state.index, state.end, last_safe_offset)
        };
        let new_end = position + self.config.codec.header_size() + len;

        {
            let mut state = self.state.borrow_mut();
            let written_end = state.written_end;
            if new_end >= written_end {
                state.tail.truncate((new_end - written_end) as usize);
            } else {
                state.tail.clear();
                state.written_end = new_end;
            }
            let entries = (last_safe_offset - self.config.base_offset + 1) as usize;
            state.index.truncate(entries * 4);
            state.end = new_end;
            state.last_offset = last_safe_offset;
            state.last_crc = crc;
        }
        self.flush_locked().await
    }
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
#[path = "../test/readwrite_segment/truncate.rs"]
pub mod tests;
