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

use fanwal::Cursor;

use super::Wal;
use super::log::{Operation, offset as wal_offset};
use crate::WalError;
use crate::reader::Record;

impl Wal {
    /// Reads the record of the entry at `offset` into `buf`: its payload is
    /// the entry, encoded.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`]: the log is closed.
    /// - [`WalError::Trimmed`], [`WalError::OffsetOutOfRange`]: the log doesn't
    ///   hold the entry durably.
    /// - [`WalError::Corrupt`], [`WalError::Io`]: reading it failed.
    pub async fn read<'b>(
        &self,
        offset: i64,
        buf: &'b mut Vec<u8>,
    ) -> Result<Record<'b>, WalError> {
        let mut cursor = None;
        self.read_with(&mut cursor, offset, buf).await
    }

    pub(crate) async fn read_with<'b>(
        &self,
        cursor: &mut Option<Cursor>,
        offset: i64,
        buf: &'b mut Vec<u8>,
    ) -> Result<Record<'b>, WalError> {
        let timer = self.metrics.read_latency.timer();
        let read = self.read_entry(cursor, offset, buf).await;
        match &read {
            Ok(_) => {
                timer.stop();
                self.metrics.read_bytes.add(buf.len() as u64);
            }
            Err(error) => {
                timer.discard();
                *cursor = None;
                if !matches!(error, WalError::Closed) {
                    self.metrics.read_errors.inc();
                }
            }
        }
        let crcs = read?;
        Ok(crcs.to_record(buf))
    }

    async fn read_entry(
        &self,
        cursor: &mut Option<Cursor>,
        offset: i64,
        buf: &mut Vec<u8>,
    ) -> Result<Crcs, WalError> {
        if self.state.borrow().closed {
            return Err(WalError::Closed);
        }
        let head = wal_offset(self.log.head());
        if offset < 0 || offset >= head {
            return Err(WalError::OffsetOutOfRange {
                offset,
                first: self.first_offset(),
                last: head - 1,
            });
        }
        let at = u64::try_from(offset).unwrap_or_default();
        if cursor.as_ref().is_none_or(|cursor| cursor.offset() != at) {
            let opened = self
                .log
                .cursor(at)
                .map_err(|error| self.error(error, Operation::Read, offset))?;
            *cursor = Some(opened);
        }
        let next = cursor.as_mut().expect("the cursor is open").next().await;
        let next = next.map_err(|error| self.error(error, Operation::Read, offset))?;
        let entry = next.ok_or(WalError::Closed)?;
        buf.clear();
        buf.extend_from_slice(&entry);
        let meta = entry.meta();
        Ok(Crcs {
            previous_crc: meta.previous_checksum.unwrap_or_default(),
            payload_crc: meta.checksum.unwrap_or_default(),
        })
    }
}

struct Crcs {
    previous_crc: u32,
    payload_crc: u32,
}

impl Crcs {
    fn to_record<'b>(&self, buf: &'b [u8]) -> Record<'b> {
        Record {
            payload: buf,
            previous_crc: self.previous_crc,
            payload_crc: self.payload_crc,
        }
    }
}

#[cfg(test)]
#[path = "../test/log/read.rs"]
mod tests;
