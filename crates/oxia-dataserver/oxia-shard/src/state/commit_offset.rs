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

//! What is committed of the log of a shard.

use crate::storage::log::WatchedOffset;

/// What this member knows to be committed of its log. The state of the shard has it, and alone moves
/// it: the quorum of a leader, as a majority holds the entries, and the worker of a follower's stream, as the
/// leader tells it. It goes from one state to the next with the log and the database.
#[derive(Debug)]
pub(crate) struct CommitOffset {
    /// The entries up to it are committed, and on the disk of this member: the log never drops them, and
    /// they can be applied. It only moves forward.
    committed: WatchedOffset,
    /// The highest commit offset that a leader told this member, which can be past what this one holds.
    /// The one above if none did.
    heard: i64,
}

impl CommitOffset {
    /// That of files that open, whose database applied the entries up to `offset`: what is applied is
    /// committed.
    pub(crate) fn at(offset: i64) -> Self {
        CommitOffset {
            committed: WatchedOffset::at(offset),
            heard: offset,
        }
    }

    /// The offset up to which the entries are committed, for everyone who reads it, or waits for it.
    pub(crate) fn committed(&self) -> &WatchedOffset {
        &self.committed
    }

    /// The entries up to `offset` are committed, and this member holds them.
    pub(crate) fn commit(&mut self, offset: i64) {
        self.committed.set(offset);
    }

    pub(crate) fn heard(&self) -> i64 {
        self.heard
    }

    /// A leader told this member that the entries up to `offset` are committed.
    pub(crate) fn hear(&mut self, offset: i64) {
        self.heard = self.heard.max(offset);
    }

    /// Forgets what the leaders told this member, which led since: it knows what its own quorum
    /// committed.
    pub(crate) fn forget_heard(&mut self) {
        self.heard = self.committed.get();
    }
}

#[cfg(test)]
#[path = "../test/state/commit_offset.rs"]
mod tests;
