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

use roble::Fs;

use super::Wal;
use crate::WalError;

impl<F: Fs> Wal<F> {
    /// Makes `first_offset` the first entry, and removes the read-only
    /// segments that end before the one holding it, calling `before_delete`
    /// first, as `trim` in Go. It does nothing when the generation changed,
    /// or when `first_offset` isn't after the first entry.
    pub(crate) async fn trim(
        &self,
        first_offset: i64,
        generation: u64,
        before_delete: impl AsyncFnOnce() -> Result<(), WalError>,
    ) -> Result<(), WalError> {
        let _files = self.files.read().await;
        let (read_only, current) = {
            let state = self.state.borrow();
            if state.closed {
                return Err(WalError::Closed);
            }
            if state.generation != generation || first_offset <= state.first_offset {
                return Ok(());
            }
            let current = state
                .current
                .as_ref()
                .ok_or(WalError::Closed)?
                .base_offset();
            (state.read_only.clone(), current)
        };
        read_only.trim(first_offset, current, before_delete).await?;
        self.trim_ops.inc();
        self.state.borrow_mut().first_offset = first_offset;
        self.record_entries();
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
#[path = "../test/log/trim.rs"]
pub mod tests;
