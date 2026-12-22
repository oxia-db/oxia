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

use super::Wal;
use super::log::Operation;
use crate::{INVALID_OFFSET, WalError};

impl Wal {
    /// Drops the entries after `last_safe_offset`, and returns the last offset
    /// of the log, as `TruncateLog` in Go. [`INVALID_OFFSET`], or an offset
    /// before the first entry, clears the log. The entries left count as
    /// synced. It waits for the appends made before it.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`], [`WalError::Failed`]: the log takes nothing
    ///   more.
    /// - [`WalError::OffsetOutOfRange`]: `last_safe_offset` is after the last
    ///   entry.
    /// - [`WalError::Io`]: the filesystem failed, which fails the log.
    pub async fn truncate(&self, last_safe_offset: i64) -> Result<i64, WalError> {
        if last_safe_offset == INVALID_OFFSET {
            self.clear().await?;
            return Ok(self.last_offset());
        }
        let _writes = self.writes.lock().await;
        let _turn = self.syncs.lock().await;
        self.check_open()?;
        self.drain().await?;
        let (first, last) = (self.first_offset(), self.state.borrow().last_appended);
        if last == INVALID_OFFSET {
            return Ok(INVALID_OFFSET);
        }
        if last_safe_offset > last {
            return Err(WalError::OffsetOutOfRange {
                offset: last_safe_offset,
                first,
                last,
            });
        }
        let head = u64::try_from(last_safe_offset + 1).unwrap_or_default();
        self.log
            .truncate(head)
            .await
            .map_err(|error| self.error(error, Operation::Write, last_safe_offset))?;
        let last = if last_safe_offset < first {
            INVALID_OFFSET
        } else {
            last_safe_offset
        };
        {
            let mut state = self.state.borrow_mut();
            state.last_appended = last;
            state.last_synced = last;
        }
        self.record_entries();
        Ok(last)
    }

    /// Removes all the entries, and their files: the next append starts the
    /// log again, at any offset, as `Clear` in Go.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`], [`WalError::Failed`]: the log takes nothing
    ///   more.
    /// - [`WalError::Io`]: the filesystem failed, which fails the log.
    pub async fn clear(&self) -> Result<(), WalError> {
        let _writes = self.writes.lock().await;
        let _turn = self.syncs.lock().await;
        self.check_open()?;
        let drained = self.drain().await;
        let cleared = match drained {
            Ok(()) => self
                .log
                .reset(0, 0)
                .await
                .map_err(|error| self.error(error, Operation::Write, INVALID_OFFSET)),
            Err(error) => Err(error),
        };
        if cleared.is_err() {
            self.metrics.write_errors.inc();
            return cleared;
        }
        {
            let mut state = self.state.borrow_mut();
            state.last_appended = INVALID_OFFSET;
            state.last_synced = INVALID_OFFSET;
        }
        self.record_entries();
        Ok(())
    }
}

#[cfg(test)]
#[path = "../test/log/truncate.rs"]
mod tests;
