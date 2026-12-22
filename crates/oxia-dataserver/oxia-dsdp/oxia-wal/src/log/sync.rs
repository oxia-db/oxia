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

use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::task::Poll;

use super::Wal;
use super::log::{Operation, State};
use crate::WalError;

impl Wal {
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

    /// Waits until the entries up to `offset`, and every entry appended
    /// before the call, are durable, sets their [`EntryCrc`]s, and moves
    /// [`last_offset`] to the last of them.
    ///
    /// The log writes the entries as they are appended, batching those that
    /// arrive while a write runs; a sync only waits. One sync waits at a
    /// time: one that starts while another waits waits for it, and returns
    /// at once if its entries are durable by then, as the writers that wait
    /// for Go's sync goroutine share its next sync.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`]: the log is closed.
    /// - [`WalError::Failed`], [`WalError::Io`]: a write failed, which fails
    ///   the log.
    ///
    /// [`EntryCrc`]: crate::EntryCrc
    /// [`last_offset`]: Self::last_offset
    pub async fn sync_to(&self, offset: i64) -> Result<(), WalError> {
        if self.state.borrow().is_synced_to(offset) {
            return Ok(());
        }
        let _turn = self.syncs.lock().await;
        self.check_open()?;
        let last_appended = {
            let state = self.state.borrow();
            if state.is_synced_to(offset) {
                return Ok(());
            }
            state.last_appended
        };
        let timer = self.metrics.sync_latency.timer();
        if let Err(error) = self.wait_durable(last_appended).await {
            timer.discard();
            self.metrics.write_errors.inc();
            return Err(error);
        }
        timer.stop();
        self.state.borrow_mut().last_synced = last_appended;
        self.record_entries();
        Ok(())
    }

    pub(super) async fn drain(&self) -> Result<(), WalError> {
        let last_appended = self.state.borrow().last_appended;
        let drained = self.wait_durable(last_appended).await;
        let mut state = self.state.borrow_mut();
        state.pending.clear();
        if drained.is_ok() {
            state.last_synced = last_appended;
        }
        drained
    }

    async fn wait_durable(&self, offset: i64) -> Result<(), WalError> {
        loop {
            let resolved = poll_fn(|cx| {
                let mut state = self.state.borrow_mut();
                let Some(front) = state
                    .pending
                    .front_mut()
                    .filter(|front| front.offset <= offset)
                else {
                    return Poll::Ready(None);
                };
                match Pin::new(&mut front.append).poll(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(result) => {
                        let pending = state.pending.pop_front().expect("the front is there");
                        Poll::Ready(Some((pending, result)))
                    }
                }
            })
            .await;
            let Some((pending, result)) = resolved else {
                return Ok(());
            };
            match result {
                Ok(meta) => pending.crc.set(meta.checksum.unwrap_or_default()),
                Err(error) => return Err(self.error(error, Operation::Write, pending.offset)),
            }
        }
    }
}

impl State {
    fn is_synced_to(&self, offset: i64) -> bool {
        !self.closed && !self.failed && self.last_synced >= offset
    }
}

#[cfg(test)]
#[path = "../test/log/sync.rs"]
mod tests;
