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
use crate::wal::WalError;
use crate::wal::file_io::{io_error, is_not_found, read_exact};
use crate::wal::segment_config::SCAN_CHUNK;

impl<F: Fs> ReadWriteSegment<F> {
    pub(super) async fn recover(&mut self, commit_offset: Option<i64>) -> Result<(), WalError> {
        let path = &self.config.txn_path;
        let full = u64::from(self.segment_size) + 1;
        let len = self
            .disk
            .len()
            .await
            .map_err(io_error("failed to stat segment file", path))?;
        // Grown sparse, as Go grows it by writing one byte past the segment
        let extended = len < full;
        if extended {
            self.disk
                .set_len(full)
                .await
                .map_err(io_error("failed to extend segment file", path))?;
        }
        self.state.get_mut().pending_file_sync = true;
        let len = len.max(full);

        // An index next to a segment reopened for writes is of what the
        // segment held, and goes stale with the first append: it is removed,
        // so that a crash before the close that writes it again doesn't leave
        // it next to newer records
        if self.config.exists {
            match self.fs.remove(&self.config.idx_path).await {
                Ok(()) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => {
                    let error = io_error(
                        "failed to remove stale segment index file",
                        &self.config.idx_path,
                    );
                    return Err(error(e));
                }
            }
        }

        let mut index = Vec::new();
        let recovery = self
            .config
            .recover_index(&self.disk, len, commit_offset, &mut index)
            .await?;
        if let Some(error) = &recovery.discarded {
            tracing::warn!(
                entry_id = recovery.last_entry_offset + 1,
                error = %error,
                "discard the corrupted uncommitted data."
            );
        }
        let state = self.state.get_mut();
        if !index.is_empty() {
            state.last_crc = recovery.last_crc;
        }
        state.index = index;
        state.end = recovery.end;
        state.written_end = recovery.end;
        state.write_high = recovery.end;
        state.last_offset = recovery.last_entry_offset;
        if self.zero_discarded_tail(len).await? {
            self.state.get_mut().dirty = true;
            self.flush().await?;
        }
        Ok(())
    }

    /// Zeroes what the recovery left after the records it recovered, when it
    /// stopped at a record that it didn't accept: the bytes of that record,
    /// and the whole records after it, are still in the file, and a later
    /// recovery would read them back as entries once new appends end where one
    /// of them starts. Returns whether it wrote anything.
    ///
    /// When the header after the last record is zero, the recovery reached the
    /// end of the records: records after a header that never reached the disk
    /// would go unnoticed, but finding them takes reading the whole segment
    /// at each open. Only the non-zero bytes are written, so that the pages
    /// that never held a record stay out of the sparse file.
    async fn zero_discarded_tail(&self, len: u64) -> Result<bool, WalError> {
        let path = &self.config.txn_path;
        let read = |offset, len| async move {
            read_exact(&self.disk, offset, len)
                .await
                .map_err(io_error("failed to read segment file", path))
        };
        let start = u64::from(self.state.borrow().end);
        let header = (u64::from(self.config.codec.header_size())).min(len - start);
        if read(start, header as u32).await?.iter().all(|&b| b == 0) {
            return Ok(false);
        }
        tracing::warn!(
            path = %path.display(),
            last_entry_offset = self.state.borrow().last_offset,
            file_offset = start,
            "Zeroing the discarded data past the last recovered entry of the wal segment."
        );
        let mut chunk_start = start;
        while chunk_start < len {
            let chunk_len = (len - chunk_start).min(SCAN_CHUNK as u64);
            let chunk = read(chunk_start, chunk_len as u32).await?;
            if let (Some(first), Some(last)) = (
                chunk.iter().position(|&b| b != 0),
                chunk.iter().rposition(|&b| b != 0),
            ) {
                let zeros = vec![0; last + 1 - first];
                let (written, _) = self
                    .disk
                    .write(
                        WriteBuf::new(zeros),
                        chunk_start + first as u64,
                        Default::default(),
                    )
                    .await;
                written.map_err(io_error(
                    "failed to zero the discarded tail of segment file",
                    path,
                ))?;
            }
            chunk_start += chunk_len;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
