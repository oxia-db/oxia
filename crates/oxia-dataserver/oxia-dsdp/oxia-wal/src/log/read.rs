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

use super::Wal;
use super::log::release;
use crate::WalError;
use crate::codec::Record;
use crate::readonly_segments;

impl<F: Fs> Wal<F> {
    /// Reads the record of the entry at `offset` into `buf`, from memory for the
    /// recent entries, and from the segments for older ones: its payload is
    /// the entry, encoded. It reads the entries appended and not synced yet
    /// too.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`]: the log is closed.
    /// - [`WalError::SegmentNotFound`], [`WalError::OffsetOutOfRange`]: the log
    ///   doesn't hold the entry.
    /// - [`WalError::Record`]: its record is corrupted.
    /// - [`WalError::Io`]: the filesystem failed.
    pub async fn read<'b>(
        &self,
        offset: i64,
        buf: &'b mut Vec<u8>,
    ) -> Result<Record<'b>, WalError> {
        let _timer = self.read_latency.timer();
        let record = self.read_record(offset, buf).await;
        if let Ok(record) = &record {
            self.read_bytes.add(record.payload.len() as u64);
        }
        record
    }

    async fn read_record<'b>(
        &self,
        offset: i64,
        buf: &'b mut Vec<u8>,
    ) -> Result<Record<'b>, WalError> {
        let _files = self.files.read().await;
        let (segment, read_only) = {
            let state = self.state.borrow();
            if state.closed {
                return Err(WalError::Closed);
            }
            if let Some(crcs) = state.recent.read(offset, buf) {
                return Ok(Record {
                    payload: buf,
                    previous_crc: crcs.previous_crc,
                    payload_crc: crcs.payload_crc,
                });
            }
            let segment = match &state.current {
                Some(current) if offset >= current.base_offset() => Some(current.clone()),
                _ => state
                    .pending_close
                    .iter()
                    .rev()
                    .find(|segment| offset >= segment.base_offset())
                    .cloned(),
            };
            (segment, state.read_only.clone())
        };
        if let Some(segment) = segment {
            let record = segment.read(offset, buf).await;
            self.count_read_error(&record);
            let released = release(segment).await;
            let record = record?;
            released?;
            return Ok(record);
        }
        let segment = read_only.get(offset).await?;
        let record = segment.read(offset, buf).await;
        self.count_read_error(&record);
        let released = readonly_segments::release(segment).await;
        let record = record?;
        released?;
        Ok(record)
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
#[path = "../test/log/read.rs"]
pub mod tests;
