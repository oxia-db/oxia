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
use super::log::release;
use crate::wal::WalError;
use crate::wal::readwrite_segment::ReadWriteSegment;

impl<F: Fs> Wal<F> {
    /// Makes the entries appended before it durable, and moves
    /// [`last_offset`] to the last of them. One sync runs at a time: one that
    /// starts while another runs waits for it, and then syncs what is left.
    ///
    /// The segments rolled over since the last sync are synced and closed
    /// first. Without [`Options::sync_data`], the entries are written to the
    /// segment, and not synced.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`]: the log is closed.
    /// - [`WalError::Io`]: a write or a sync failed. The next sync tries again.
    ///
    /// [`last_offset`]: Self::last_offset
    /// [`Options::sync_data`]: crate::wal::Options::sync_data
    pub async fn sync(&self) -> Result<(), WalError> {
        let _files = self.files.read().await;
        let _turn = self.syncs.lock().await;
        let (current, pending, last_appended) = {
            let state = self.state.borrow();
            if state.closed {
                return Err(WalError::Closed);
            }
            if state.pending_close.is_empty() && state.last_synced == state.last_appended {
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
        for segment in pending {
            segment.sync_file_if_needed().await?;
            segment.flush().await?;
            {
                let mut state = self.state.borrow_mut();
                state.pending_close.remove(0);
                state.read_only.add(segment.base_offset());
            }
            release(segment).await?;
        }
        if self.options.sync_data {
            current.sync_file_if_needed().await?;
            current.flush().await?;
        } else {
            current.write().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
