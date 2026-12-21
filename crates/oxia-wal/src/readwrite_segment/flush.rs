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

use std::cell::RefCell;
use std::future::poll_fn;
use std::mem;
use std::task::{Poll, Waker};

use roble::{Disk, Fs, WriteBuf};

use super::readwrite_segment::{ReadWriteSegment, State};
use crate::WalError;
use crate::file_io::io_error;

impl<F: Fs> ReadWriteSegment<F> {
    /// Writes the records that the file doesn't have yet, and syncs it: the
    /// entries appended before it began are durable once it returns. A flush
    /// that starts while one runs waits for it, and then flushes what is left.
    ///
    /// A record that a crash cuts short was never acknowledged: the recovery
    /// discards it.
    ///
    /// # Errors
    ///
    /// [`WalError::Io`]: the write or the sync failed. The records stay in memory
    /// until a sync succeeds, and the next flush writes them again before it
    /// syncs: after a failed sync, Linux may have marked the pages it couldn't
    /// write as clean, so a sync alone would succeed with the records not on
    /// the disk. Go's segment only syncs its mapping again, so its sync can
    /// succeed with the records lost.
    pub async fn flush(&self) -> Result<(), WalError> {
        let _turn = self.flush_turn().await;
        self.flush_locked().await
    }

    /// Writes the records that the file doesn't have yet, without syncing it,
    /// as the Go segment leaves its mapping's pages to the kernel: the log
    /// does this when it doesn't sync. A later [`flush`] syncs them.
    ///
    /// # Errors
    ///
    /// [`WalError::Io`]: the write failed. The records stay in memory, and the
    /// next write or flush writes them again.
    ///
    /// [`flush`]: Self::flush
    pub async fn write(&self) -> Result<(), WalError> {
        let _turn = self.flush_turn().await;
        if !self.state.borrow().has_writes() {
            return Ok(());
        }
        let (from, to) = self.write_locked().await?;
        self.forget_written(from, to);
        Ok(())
    }

    pub(super) async fn flush_locked(&self) -> Result<(), WalError> {
        {
            let state = self.state.borrow();
            if !state.has_writes() && !state.dirty {
                return Ok(());
            }
        }
        let (from, to) = self.write_locked().await?;
        self.disk
            .sync_data(Default::default())
            .await
            .map_err(io_error(
                "failed to sync segment file",
                &self.config.txn_path,
            ))?;
        self.forget_written(from, to);
        self.state.borrow_mut().dirty = false;
        Ok(())
    }

    async fn write_locked(&self) -> Result<(u32, u32), WalError> {
        let path = &self.config.txn_path;
        let (buf, from, to, zero_to) = {
            let mut state = self.state.borrow_mut();
            let mut buf = mem::take(&mut state.write_buf);
            buf.clear();
            buf.extend_from_slice(&state.tail);
            let (from, to) = (state.written_end, state.end);
            let zero_to = state.write_high.max(to);
            state.write_high = zero_to;
            (buf, from, to, zero_to)
        };
        if !buf.is_empty() {
            self.state.borrow_mut().dirty = true;
            let (written, buf) = self
                .disk
                .write(WriteBuf::new(buf), u64::from(from), Default::default())
                .await;
            self.state.borrow_mut().write_buf = buf.into_vec();
            written.map_err(io_error("failed to write segment file", path))?;
        } else {
            self.state.borrow_mut().write_buf = buf;
        }
        if zero_to > to {
            self.state.borrow_mut().dirty = true;
            let zeros = vec![0; (zero_to - to) as usize];
            let (written, _) = self
                .disk
                .write(WriteBuf::new(zeros), u64::from(to), Default::default())
                .await;
            written.map_err(io_error("failed to zero segment file", path))?;
        }
        Ok((from, to))
    }

    fn forget_written(&self, from: u32, to: u32) {
        let mut state = self.state.borrow_mut();
        state.tail.drain(..(to - from) as usize);
        state.written_end = to;
        state.write_high = to;
    }

    /// Syncs the file once after it was opened, in full as the Go segment's
    /// fsync does, and its directory, so that its size and its name are durable
    /// (D22). The log calls it before it acknowledges the first entries of the
    /// segment: creating the segment happens on the path of an append, and
    /// doesn't wait for the syncs. It syncs a segment that it finds whole too,
    /// where Go's syncs only one it grew: an earlier open may have created it,
    /// and closed it before any sync, which leaves its name not durable.
    pub async fn sync_file_if_needed(&self) -> Result<(), WalError> {
        if !self.state.borrow().pending_file_sync {
            return Ok(());
        }
        let path = &self.config.txn_path;
        self.disk
            .sync(Default::default())
            .await
            .map_err(io_error("failed to sync segment file", path))?;
        let dir = self.config.dir();
        self.fs
            .sync_dir(dir)
            .await
            .map_err(io_error("failed to sync the wal directory", dir))?;
        self.state.borrow_mut().pending_file_sync = false;
        Ok(())
    }

    /// Waits for the flush that runs, and takes its turn: one runs at a time.
    pub(super) async fn flush_turn(&self) -> FlushTurn<'_> {
        poll_fn(|cx| {
            let mut state = self.state.borrow_mut();
            if state.flushing {
                state.flush_waiters.push(cx.waker().clone());
                Poll::Pending
            } else {
                state.flushing = true;
                Poll::Ready(())
            }
        })
        .await;
        FlushTurn(&self.state)
    }
}

/// The turn of a flush, which wakes the next one when it ends, dropped or not.
pub(super) struct FlushTurn<'a>(&'a RefCell<State>);

impl Drop for FlushTurn<'_> {
    fn drop(&mut self) {
        let waiters = {
            let mut state = self.0.borrow_mut();
            state.flushing = false;
            mem::take(&mut state.flush_waiters)
        };
        waiters.into_iter().for_each(Waker::wake);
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
#[path = "../test/readwrite_segment/flush.rs"]
pub mod tests;
