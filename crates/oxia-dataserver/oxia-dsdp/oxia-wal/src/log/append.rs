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

use std::mem;

use buffa::Message;
use oxia_proto::replication::LogEntry;

use super::Wal;
use super::log::{Operation, Pending};
use crate::entry_crc::EntryCrc;
use crate::{INVALID_OFFSET, WalError};

impl Wal {
    /// Appends `entry`, syncs it, and returns the CRC of its record, which
    /// chains after the CRCs of the entries before it.
    ///
    /// # Errors
    ///
    /// Those of [`append_async`] and of [`sync`].
    ///
    /// [`append_async`]: Self::append_async
    /// [`sync`]: Self::sync
    pub async fn append(&self, entry: &LogEntry) -> Result<u32, WalError> {
        let crc = self.append_async(entry, None).await?;
        self.sync().await?;
        Ok(crc.crc().unwrap_or_default())
    }

    /// Appends `entry` without waiting for it to be durable: [`sync`] waits
    /// for it, sets the returned [`EntryCrc`] and moves [`last_offset`] to it.
    /// The entry is encoded and copied before it returns, and isn't kept.
    ///
    /// The first entry of an empty log can be at any offset, after a snapshot
    /// is installed: its record then chains after `previous_crc`, or after 0,
    /// as Go restarts its log there.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`], [`WalError::Failed`]: the log takes nothing
    ///   more.
    /// - [`WalError::InvalidOffset`]: the offset is negative.
    /// - [`WalError::InvalidNextOffset`]: the offset isn't the one after the
    ///   last entry.
    /// - [`WalError::EmptyPayload`]: the entry encodes to nothing.
    /// - [`WalError::EntryTooLarge`]: the entry is larger than
    ///   [`max_entry_size`].
    /// - [`WalError::Io`]: restarting an empty log at the offset failed, which
    ///   fails the log.
    ///
    /// [`sync`]: Self::sync
    /// [`last_offset`]: Self::last_offset
    /// [`max_entry_size`]: Self::max_entry_size
    pub async fn append_async(
        &self,
        entry: &LogEntry,
        previous_crc: Option<u32>,
    ) -> Result<EntryCrc, WalError> {
        let _timer = self.metrics.append_latency.timer();
        let _writes = self.writes.lock().await;
        let appended = self.append_entry(entry, previous_crc).await;
        if let Err(error) = &appended
            && !matches!(error, WalError::Closed)
        {
            self.metrics.write_errors.inc();
        }
        appended
    }

    async fn append_entry(
        &self,
        entry: &LogEntry,
        previous_crc: Option<u32>,
    ) -> Result<EntryCrc, WalError> {
        self.check_next_offset(entry.offset)?;
        let mut payload = mem::take(&mut self.state.borrow_mut().payload);
        payload.clear();
        entry.encode(&mut payload);
        let appended = self
            .append_payload(entry.offset, &payload, previous_crc)
            .await;
        if appended.is_ok() {
            self.metrics.append_bytes.add(payload.len() as u64);
        }
        self.state.borrow_mut().payload = payload;
        appended
    }

    fn check_next_offset(&self, offset: i64) -> Result<(), WalError> {
        self.check_open()?;
        if offset < 0 {
            return Err(WalError::InvalidOffset { offset });
        }
        let last_appended = self.state.borrow().last_appended;
        if last_appended != INVALID_OFFSET && offset != last_appended + 1 {
            return Err(WalError::InvalidNextOffset {
                offset,
                expected: last_appended + 1,
            });
        }
        Ok(())
    }

    async fn append_payload(
        &self,
        offset: i64,
        payload: &[u8],
        previous_crc: Option<u32>,
    ) -> Result<EntryCrc, WalError> {
        if payload.is_empty() {
            return Err(WalError::EmptyPayload);
        }
        let (size, max) = (payload.len(), self.max_entry_size());
        if size > max {
            return Err(WalError::EntryTooLarge { size, max });
        }
        let empty = self.state.borrow().last_appended == INVALID_OFFSET;
        let next = u64::try_from(offset).unwrap_or_default();
        if empty && (next != 0 || self.log.next_offset() != 0) {
            self.log
                .reset(next, previous_crc.unwrap_or_default())
                .await
                .map_err(|error| self.error(error, Operation::Write, offset))?;
        }
        let append = self.log.append(payload);
        let crc = EntryCrc::default();
        let mut state = self.state.borrow_mut();
        state.last_appended = offset;
        state.pending.push_back(Pending {
            offset,
            append,
            crc: crc.clone(),
        });
        Ok(crc)
    }
}

#[cfg(test)]
#[path = "../test/log/append.rs"]
mod tests;
