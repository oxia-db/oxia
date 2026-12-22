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

use std::cmp::Reverse;
use std::mem;
use std::path::Path;
use std::rc::Rc;

use roble::{DirEntry, Fs};

use super::Wal;
use super::log::{release, unique};
use crate::file_io::io_error;
use crate::readonly_segments;
use crate::{INVALID_OFFSET, WalError};

impl<F: Fs> Wal<F> {
    /// Drops the entries after `last_safe_offset`, and returns the last offset
    /// of the log: their records are zeroed, and the segments after the one
    /// that holds `last_safe_offset` are removed. [`INVALID_OFFSET`] clears
    /// the log. The entries left count as synced.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`]: the log is closed.
    /// - [`WalError::OffsetOutOfRange`]: `last_safe_offset` is after the last
    ///   entry.
    /// - [`WalError::Io`], [`WalError::Record`]: the filesystem failed, or a segment
    ///   is corrupted. The log may be left without a segment to append to:
    ///   then it can only be closed.
    pub async fn truncate(&self, last_safe_offset: i64) -> Result<i64, WalError> {
        if last_safe_offset == INVALID_OFFSET {
            self.clear().await?;
            return Ok(self.last_offset());
        }
        let _writes = self.writes.lock().await;
        let _files = self.files.write().await;
        let current = self.current()?;
        {
            let mut state = self.state.borrow_mut();
            state.generation += 1;
            state.recent.truncate(last_safe_offset);
        }
        self.drain_pending().await?;
        if self.state.borrow().last_appended == INVALID_OFFSET {
            return Ok(INVALID_OFFSET);
        }
        if last_safe_offset >= current.base_offset() {
            current.truncate(last_safe_offset).await?;
        } else {
            self.state.borrow_mut().current = None;
            unique(current).delete().await?;
            let read_only = self.read_only();
            loop {
                match read_only.pop_highest().await? {
                    None => {
                        self.clear_locked().await?;
                        return Ok(self.last_offset());
                    }
                    Some(segment) if last_safe_offset >= segment.base_offset() => {
                        let (base_offset, last_crc) = (segment.base_offset(), segment.last_crc());
                        readonly_segments::release(segment).await?;
                        let current = Rc::new(self.open_segment(base_offset, last_crc).await?);
                        self.state.borrow_mut().current = Some(current.clone());
                        current.truncate(last_safe_offset).await?;
                        break;
                    }
                    Some(segment) => unique(segment).delete().await?,
                }
            }
        }
        {
            let mut state = self.state.borrow_mut();
            state.last_appended = last_safe_offset;
            state.last_synced = last_safe_offset;
        }
        self.record_entries();
        Ok(last_safe_offset)
    }

    /// Removes all the entries, and their files: the next append starts the
    /// log again, at any offset. If it stops, as when the process is killed,
    /// the log opens again with its first entries, without a gap.
    ///
    /// # Errors
    ///
    /// - [`WalError::Closed`]: the log is closed.
    /// - [`WalError::Io`]: the filesystem failed. The log may be left without a
    ///   segment to append to: then it can only be closed.
    pub async fn clear(&self) -> Result<(), WalError> {
        let _writes = self.writes.lock().await;
        let _files = self.files.write().await;
        if self.state.borrow().closed {
            return Err(WalError::Closed);
        }
        self.clear_locked().await
    }

    pub(super) async fn drain_pending(&self) -> Result<(), WalError> {
        let pending = mem::take(&mut self.state.borrow_mut().pending_close);
        let mut result = Ok(());
        for segment in pending {
            let base_offset = segment.base_offset();
            let synced = segment.sync_file_if_needed().await;
            let flushed = segment.flush().await;
            let closed = release(segment).await;
            result = result.and(synced).and(flushed).and(closed);
            self.read_only().add(base_offset);
        }
        result
    }

    async fn clear_locked(&self) -> Result<(), WalError> {
        let cleared = self.clear_files().await;
        if cleared.is_err() {
            self.write_errors.inc();
        }
        self.record_entries();
        cleared
    }

    async fn clear_files(&self) -> Result<(), WalError> {
        {
            let mut state = self.state.borrow_mut();
            state.generation += 1;
            state.recent.clear();
        }
        let drained = self.drain_pending().await;
        let current = self.state.borrow_mut().current.take();
        let closed = match current {
            Some(current) => unique(current).close().await,
            None => Ok(()),
        };
        let read_only = self.read_only().close().await;
        let removed = self.remove_files().await;
        drained.and(closed).and(read_only).and(removed)?;

        let current = self.open_segment(0, 0).await?;
        self.state.borrow_mut().current = Some(Rc::new(current));
        self.reopen_read_only().await?;
        let mut state = self.state.borrow_mut();
        state.first_offset = INVALID_OFFSET;
        state.last_appended = INVALID_OFFSET;
        state.last_synced = INVALID_OFFSET;
        Ok(())
    }

    pub(super) async fn remove_files(&self) -> Result<(), WalError> {
        let mut files = self.fs.list(&self.path).await.map_err(io_error(
            "failed to list files in wal directory",
            &self.path,
        ))?;
        // From the last segment to the first, as a truncation: those left by a
        // process that is killed have no gap
        files.sort_by_key(|file| Reverse(base_offset(file)));
        for file in files {
            let path = self.path.join(&file.name);
            self.fs
                .remove(&path)
                .await
                .map_err(io_error("failed to remove wal file", &path))?;
        }
        self.fs
            .sync_dir(&self.path)
            .await
            .map_err(io_error("failed to sync the wal directory", &self.path))
    }
}

/// The base offset of the segment of `file`, which names it.
fn base_offset(file: &DirEntry) -> Option<i64> {
    Path::new(&file.name).file_stem()?.to_str()?.parse().ok()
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
#[path = "../test/log/truncate.rs"]
pub mod tests;
