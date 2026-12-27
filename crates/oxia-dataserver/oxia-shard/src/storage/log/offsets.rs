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

//! The offsets of a shard that its log watches, and that others wait for.

use fanwal::{CommitSubscription, CommitWatch};
use oxia_db::INVALID_OFFSET;

/// An offset that others wait for, which only moves forward, or [`INVALID_OFFSET`] until the first
/// entry. The clones are the same one.
///
/// A log watches two of them, and one owner moves each: who has the
/// [`CommitOffset`](crate::state::CommitOffset) moves the commit offset, and the
/// [`ApplyWorker`](crate::state::apply_committed::ApplyWorker) the applied one.
#[derive(Clone, Debug)]
pub(crate) struct WatchedOffset(CommitWatch);

impl WatchedOffset {
    pub(crate) fn at(offset: i64) -> Self {
        WatchedOffset(CommitWatch::new(u64::try_from(offset).ok()))
    }

    pub(crate) fn get(&self) -> i64 {
        self.0.get().map_or(INVALID_OFFSET, to_offset)
    }

    /// Moves it to `offset`, if that is forward.
    pub(crate) fn set(&self, offset: i64) {
        if let Ok(offset) = u64::try_from(offset) {
            self.0.set(offset);
        }
    }

    pub(crate) fn subscribe(&self) -> OffsetSubscription {
        OffsetSubscription(self.0.subscribe())
    }

    /// For the log, which reads it.
    pub(super) fn watch(&self) -> &CommitWatch {
        &self.0
    }
}

/// For a task that waits for an offset that moves.
#[derive(Debug)]
pub(crate) struct OffsetSubscription(CommitSubscription);

impl OffsetSubscription {
    /// Waits until it moves to the entry at `offset`, or past it. Dropped, it doesn't wait any more.
    /// It allocates nothing.
    pub(crate) fn wait(&mut self, offset: i64) -> impl Future<Output = ()> + use<'_> {
        self.0.wait(u64::try_from(offset).unwrap_or(0))
    }
}

/// An offset of fanwal as an offset of the shard.
pub(crate) fn to_offset(offset: u64) -> i64 {
    i64::try_from(offset).unwrap_or(i64::MAX)
}

#[cfg(test)]
#[path = "../../test/storage/log/offsets.rs"]
mod tests;
