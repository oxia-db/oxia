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

use std::rc::Rc;

use roble::Fs;

use super::Wal;
use super::log::{State, release};
use crate::WalError;
use crate::readwrite_segment::ReadWriteSegment;

impl<F: Fs> Wal<F> {
    /// Makes the entries appended before it durable, and moves
    /// [`last_offset`] to the last of them, as [`sync_to`](Self::sync_to) does
    /// up to an entry.
    ///
    /// # Errors
    ///
    /// Those of [`sync_to`](Self::sync_to).
    ///
    /// [`last_offset`]: Self::last_offset
    pub async fn sync(&self) -> Result<(), WalError> {
        let last_appended = self.state.borrow().last_appended;
        self.sync_to(last_appended).await
    }

    /// Makes the entries up to `offset` durable, with every entry appended
    /// before it syncs, and moves [`last_offset`] to the last of them.
    ///
    /// One sync runs at a time: one that starts while another runs waits for
    /// it, and then syncs if entries up to `offset` are left. So the writers
    /// that wait for a sync share the next one, as Go's sync goroutine answers
    /// the requests that it drains together, and an entry that is durable
    /// doesn't wait for the ones appended since.
    ///
    /// The segments rolled over since the last sync are synced and closed
    /// first. Without [`Options::sync_data`], the entries are written to their
    /// segments, and not synced, and a roll-over closes its segment itself: a
    /// sync closes it only when the roll-over failed or was dropped first.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`]: the log is closed.
    /// - [`WalError::Io`]: a write or a sync failed. The next sync tries again.
    ///
    /// [`last_offset`]: Self::last_offset
    /// [`Options::sync_data`]: crate::Options::sync_data
    pub async fn sync_to(&self, offset: i64) -> Result<(), WalError> {
        if self.state.borrow().is_synced_to(offset) {
            return Ok(());
        }
        let _files = self.files.read().await;
        let _turn = self.syncs.lock().await;
        let (current, pending, last_appended) = {
            let state = self.state.borrow();
            if state.closed {
                return Err(WalError::Closed);
            }
            if state.is_synced_to(offset) {
                return Ok(());
            }
            let current = state.current.clone().ok_or(WalError::Closed)?;
            (current, state.pending_close.clone(), state.last_appended)
        };
        let timer = self.sync_latency.timer();
        let synced = self.sync_segments(current, pending).await;
        if synced.is_err() {
            // Go records the syncs that succeed only
            timer.discard();
            self.write_errors.inc();
            return synced;
        }
        timer.stop();
        self.state.borrow_mut().last_synced = last_appended;
        self.record_entries();
        Ok(())
    }

    async fn sync_segments(
        &self,
        current: Rc<ReadWriteSegment<F>>,
        pending: Vec<Rc<ReadWriteSegment<F>>>,
    ) -> Result<(), WalError> {
        self.close_pending(pending).await?;
        if self.options.sync_data {
            current.sync_file_if_needed().await?;
            current.flush().await?;
        } else {
            current.write().await?;
        }
        Ok(())
    }

    /// Closes the segments rolled over, `pending`, oldest first, once their
    /// records are synced, or without [`Options::sync_data`] written to their
    /// files: until then a segment stays pending, and readable, for the next
    /// sync to close if this fails or is dropped. The caller holds the turn of
    /// the syncs.
    ///
    /// [`Options::sync_data`]: crate::Options::sync_data
    pub(super) async fn close_pending(
        &self,
        pending: Vec<Rc<ReadWriteSegment<F>>>,
    ) -> Result<(), WalError> {
        for segment in pending {
            segment.sync_file_if_needed().await?;
            if self.options.sync_data {
                segment.flush().await?;
            } else {
                segment.write().await?;
            }
            {
                let mut state = self.state.borrow_mut();
                state.pending_close.remove(0);
                state.read_only.add(segment.base_offset());
            }
            release(segment).await?;
        }
        Ok(())
    }
}

impl<F: Fs> State<F> {
    /// Whether the entries up to `offset` are durable, and the segments rolled
    /// over closed.
    fn is_synced_to(&self, offset: i64) -> bool {
        !self.closed && self.pending_close.is_empty() && self.last_synced >= offset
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
#[path = "../test/log/sync.rs"]
pub mod tests;
