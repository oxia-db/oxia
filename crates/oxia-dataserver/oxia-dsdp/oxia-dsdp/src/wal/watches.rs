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

//! The offsets that the log of a shard reads, and that the shard moves.

use fanwal::{CommitSubscription, CommitWatch};

use super::log::{INVALID_OFFSET, to_offset};

/// The commit offset and the applied offset of a shard on this member, in the
/// watches of its log. Both only move forward: a log that starts over before
/// them takes new ones.
///
/// The commit offset has one owner at a time, which sets it: the quorum of a
/// leader, or the stream of a follower. Everyone else subscribes to it.
#[derive(Clone, Debug)]
pub(crate) struct Watches {
    /// What a majority holds, and this member too: the log never drops an entry
    /// up to it.
    pub(super) commit: CommitWatch,
    /// What the database applied: the log trims up to it.
    pub(super) applied: CommitWatch,
}

impl Watches {
    /// The watches of a shard whose database applied the entries up to
    /// `offset`, which are committed, or none at [`INVALID_OFFSET`].
    pub(crate) fn at(offset: i64) -> Self {
        let watch = || CommitWatch::new(u64::try_from(offset).ok());
        Watches {
            commit: watch(),
            applied: watch(),
        }
    }

    pub(crate) fn commit_offset(&self) -> i64 {
        self.commit.get().map_or(INVALID_OFFSET, to_offset)
    }

    pub(crate) fn applied_offset(&self) -> i64 {
        self.applied.get().map_or(INVALID_OFFSET, to_offset)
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

    /// For a task that waits for the commit offset.
    pub(crate) fn subscribe(&self) -> CommitSubscription {
        self.commit.subscribe()
    }
}
