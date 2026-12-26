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

//! How far the log of a shard is committed and applied on this member.

use std::cell::Cell;
use std::rc::Rc;

use fanwal::{CommitSubscription, CommitWatch};
use oxia_db::INVALID_OFFSET;

/// The commit offset and the applied offset of a shard on this member, in the
/// watches of its log, and the commit offset that its leader told it. The first two only move
/// forward: a log that starts over before them takes new ones. The clones share all of them.
///
/// The commit offset has one owner at a time, which sets it: the quorum of a
/// leader, or the stream of a follower. Everyone else subscribes to it.
#[derive(Clone, Debug)]
pub(crate) struct Offsets {
    /// What a majority holds, and this member too: the log never drops an entry
    /// up to it.
    pub(super) commit: CommitWatch,
    /// What the database applied: the log trims up to it.
    pub(super) applied: CommitWatch,
    /// The highest commit offset that a leader told this member, or its own if none did. It
    /// can be past what the member holds. The stream of a follower raises it.
    heard: Rc<Cell<i64>>,
}

impl Offsets {
    /// The offsets of a shard whose database applied the entries up to `offset`, which are
    /// committed, or none at [`INVALID_OFFSET`].
    pub(crate) fn at(offset: i64) -> Self {
        let watch = || CommitWatch::new(u64::try_from(offset).ok());
        Offsets {
            commit: watch(),
            applied: watch(),
            heard: Rc::new(Cell::new(offset)),
        }
    }

    pub(crate) fn commit_offset(&self) -> i64 {
        self.commit.get().map_or(INVALID_OFFSET, to_offset)
    }

    pub(crate) fn applied_offset(&self) -> i64 {
        self.applied.get().map_or(INVALID_OFFSET, to_offset)
    }

    /// The highest commit offset that a leader told this member, which can be past what the
    /// member holds.
    pub(crate) fn heard_offset(&self) -> i64 {
        self.heard.get()
    }

    /// Moves the commit offset to `offset`, if that is forward. The caller owns
    /// it, and this member holds the entry.
    pub(crate) fn set_commit(&self, offset: i64) {
        if let Ok(offset) = u64::try_from(offset) {
            self.commit.set(offset);
        }
    }

    /// Moves the applied offset to `offset`: an applied entry is committed.
    pub(crate) fn set_applied(&self, offset: i64) {
        self.set_commit(offset);
        if let Ok(offset) = u64::try_from(offset) {
            self.applied.set(offset);
        }
    }

    /// A leader told this member that the entries up to `offset` are committed.
    pub(crate) fn hear(&self, offset: i64) {
        self.heard.set(offset.max(self.heard_offset()));
    }

    /// Forgets what the leaders told this member, which led since: it knows what its own
    /// quorum committed.
    pub(crate) fn forget_heard(&self) {
        self.heard.set(self.commit_offset());
    }

    /// For a task that waits for the commit offset.
    pub(crate) fn subscribe(&self) -> CommitSubscription {
        self.commit.subscribe()
    }
}

/// An offset of fanwal as an offset of the shard.
pub(crate) fn to_offset(offset: u64) -> i64 {
    i64::try_from(offset).unwrap_or(i64::MAX)
}

#[cfg(test)]
#[path = "../../test/replica/storage/offsets.rs"]
mod tests;
