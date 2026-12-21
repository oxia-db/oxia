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
use crate::readonly_segments::{ReadOnlySegments, list_segments};
use crate::segment_config::SegmentConfig;
use crate::{INVALID_OFFSET, WalError};

impl<F: Fs> Wal<F> {
    pub(super) async fn recover(&self) -> Result<(), WalError> {
        let mut segments = list_segments(&self.fs, &self.path).await?;
        let mut last_crc = 0;
        while let [.., previous, last] = segments[..] {
            match self.last_crc_before(previous, last).await {
                Ok(crc) => {
                    last_crc = crc;
                    break;
                }
                Err(WalError::EmptySegment { .. } | WalError::SegmentNotFound { .. }) => {}
                Err(e) => return Err(e),
            }
            self.discard_trailing_segment(last).await?;
            segments.pop();
        }
        let first = segments.first().copied().unwrap_or(0);
        let last = segments.last().copied().unwrap_or(0);
        let current = self.open_segment(last, last_crc).await?;
        let mut state = self.state.borrow_mut();
        let last_offset = current.last_offset();
        state.last_appended = last_offset;
        state.last_synced = last_offset;
        state.first_offset = if first != last {
            first
        } else if last_offset >= 0 {
            current.base_offset()
        } else {
            INVALID_OFFSET
        };
        state.current = Some(Rc::new(current));
        Ok(())
    }

    /// The CRC of entry `last - 1`, which the first record of the segment of
    /// `last` chains after: the segment of `previous` ends with it, unless a
    /// crash cut that segment short. When the index of that segment says it
    /// is short, the index is rebuilt from the records, and asked again: an
    /// index file older than the records would say so of a whole segment.
    async fn last_crc_before(&self, previous: i64, last: i64) -> Result<u32, WalError> {
        let found = self.read_only().last_crc(last - 1).await;
        if !matches!(found, Err(WalError::SegmentNotFound { .. })) {
            return found;
        }
        SegmentConfig::try_new(&self.fs, &self.path, previous)
            .await?
            .remove_index(&self.fs)
            .await?;
        self.read_only().close().await?;
        self.reopen_read_only().await?;
        self.read_only().last_crc(last - 1).await
    }

    async fn discard_trailing_segment(&self, base_offset: i64) -> Result<(), WalError> {
        tracing::warn!(
            wal_path = %self.path.display(),
            base_offset,
            "Discarding trailing wal segment that follows a segment with missing entries."
        );
        SegmentConfig::try_new(&self.fs, &self.path, base_offset)
            .await?
            .remove_files(&self.fs)
            .await?;
        self.read_only().close().await?;
        self.reopen_read_only().await
    }

    pub(super) async fn reopen_read_only(&self) -> Result<(), WalError> {
        let read_only =
            ReadOnlySegments::open(self.fs.clone(), self.runtime.clone(), &self.path).await?;
        self.state.borrow_mut().read_only = Rc::new(read_only);
        Ok(())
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
#[path = "../test/log/recovery.rs"]
pub mod tests;
