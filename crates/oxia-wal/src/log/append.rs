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
use std::rc::Rc;

use buffa::Message;
use oxia_proto::replication::LogEntry;
use roble::Fs;

use super::Wal;
use super::log::unique;
use crate::readwrite_segment::ReadWriteSegment;
use crate::{INVALID_OFFSET, WalError};

impl<F: Fs> Wal<F> {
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
        Ok(crc)
    }

    /// Appends `entry` without syncing it, and returns the CRC of its record:
    /// [`sync`] makes it durable, and [`last_offset`] reach it. The entry is
    /// encoded before it returns, and isn't kept.
    ///
    /// The first entry of an empty log can be at any offset, after a snapshot
    /// is installed: its record then chains after `previous_crc`, or after 0.
    /// A segment that fills up is rolled over: the next one starts at the
    /// entry.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`]: the log is closed.
    /// - [`WalError::InvalidOffset`]: the offset is negative.
    /// - [`WalError::InvalidNextOffset`]: the offset isn't the one after the last
    ///   entry.
    /// - [`WalError::EmptyPayload`]: the entry encodes to nothing.
    /// - [`WalError::SegmentFull`]: the entry is larger than
    ///   [`max_entry_size`].
    /// - [`WalError::Io`]: rolling the segment over failed.
    ///
    /// [`sync`]: Self::sync
    /// [`last_offset`]: Self::last_offset
    /// [`max_entry_size`]: Self::max_entry_size
    pub async fn append_async(
        &self,
        entry: &LogEntry,
        previous_crc: Option<u32>,
    ) -> Result<u32, WalError> {
        let _timer = self.append_latency.timer();
        let _writes = self.writes.lock().await;
        let appended = self.append_entry(entry, previous_crc).await;
        match &appended {
            Ok(_) | Err(WalError::Closed) => {}
            Err(_) => self.write_errors.inc(),
        }
        appended
    }

    async fn append_entry(
        &self,
        entry: &LogEntry,
        previous_crc: Option<u32>,
    ) -> Result<u32, WalError> {
        self.check_next_offset(entry.offset)?;
        let mut payload = mem::take(&mut self.state.borrow_mut().payload);
        payload.clear();
        entry.encode(&mut payload);
        let appended = self
            .append_payload(entry.offset, &payload, previous_crc)
            .await;
        if appended.is_ok() {
            self.append_bytes.add(payload.len() as u64);
        }
        self.state.borrow_mut().payload = payload;
        appended
    }

    fn check_next_offset(&self, offset: i64) -> Result<(), WalError> {
        let state = self.state.borrow();
        if state.closed {
            return Err(WalError::Closed);
        }
        if offset < 0 {
            return Err(WalError::InvalidOffset { offset });
        }
        if state.last_appended != INVALID_OFFSET && offset != state.last_appended + 1 {
            return Err(WalError::InvalidNextOffset {
                offset,
                expected: state.last_appended + 1,
            });
        }
        Ok(())
    }

    async fn append_payload(
        &self,
        offset: i64,
        payload: &[u8],
        previous_crc: Option<u32>,
    ) -> Result<u32, WalError> {
        let restart = {
            let state = self.state.borrow();
            state.last_appended == INVALID_OFFSET
                && offset != 0
                && state.current.as_ref().is_none_or(|c| c.base_offset() == 0)
        };
        if restart {
            self.restart_at(offset, previous_crc.unwrap_or(0)).await?;
        }
        let mut current = self.current()?;
        let previous_crc = current.last_crc();
        match current.append(offset, payload) {
            Ok(()) => {}
            Err(WalError::SegmentFull { .. }) => {
                current = self.roll_over(current).await?;
                current.append(offset, payload)?;
            }
            Err(e) => return Err(e),
        }
        let payload_crc = current.last_crc();
        let mut state = self.state.borrow_mut();
        state.last_appended = offset;
        let first = state.first_offset == INVALID_OFFSET;
        if first {
            state.first_offset = offset;
        }
        state
            .recent
            .push(offset, payload, previous_crc, payload_crc);
        drop(state);
        if first {
            self.record_entries();
        }
        Ok(payload_crc)
    }

    async fn restart_at(&self, offset: i64, last_crc: u32) -> Result<(), WalError> {
        let _files = self.files.write().await;
        let current = {
            let mut state = self.state.borrow_mut();
            state.recent.clear();
            state.current.take()
        };
        if let Some(current) = current {
            unique(current).delete().await?;
        }
        let current = self.open_segment(offset, last_crc).await?;
        self.state.borrow_mut().current = Some(Rc::new(current));
        Ok(())
    }

    /// Opens the next segment for the appends, and leaves `rolled` pending
    /// until its records are in its file: a sync closes it, or without
    /// [`Options::sync_data`] the roll-over itself, as Go's does. If that
    /// fails, or the append is dropped, the next sync closes it.
    ///
    /// [`Options::sync_data`]: crate::Options::sync_data
    async fn roll_over(
        &self,
        rolled: Rc<ReadWriteSegment<F>>,
    ) -> Result<Rc<ReadWriteSegment<F>>, WalError> {
        let base_offset = self.state.borrow().last_appended + 1;
        let next = Rc::new(self.open_segment(base_offset, rolled.last_crc()).await?);
        {
            let mut state = self.state.borrow_mut();
            state.current = Some(next.clone());
            state.pending_close.push(rolled);
        }
        if !self.options.sync_data {
            let _turn = self.syncs.lock().await;
            let pending = self.state.borrow().pending_close.clone();
            self.close_pending(pending).await?;
        }
        Ok(next)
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
#[path = "../test/log/append.rs"]
pub mod tests;
