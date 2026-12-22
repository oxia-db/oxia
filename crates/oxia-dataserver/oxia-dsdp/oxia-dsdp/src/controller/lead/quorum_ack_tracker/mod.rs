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

//! The offsets of a leader's log, from `quorum_ack_tracker.go`: the head
//! offset, the last entry that the leader synced to its log, and the commit
//! offset, the last one that a majority of the replicas holds, as the cursors
//! of the followers learn from their acknowledgments.
//!
//! What waits for the offsets waits with a [`ProgressWaiter`], which every
//! advance wakes, as Go's goroutines wait on a condition. Go also queues the
//! callbacks of the leader's writes in its tracker, by offset, and runs them on
//! a goroutine of its own once their entries are committed: here, the one task
//! that applies the committed entries waits for the commit offset, and keeps
//! the writes in the order of their offsets (`docs/rust/2-architecture.md`
//! §3.2).
//!
//! The acker of an observer, such as a member of a split child, doesn't count
//! for the commit offset ([`new_no_op_cursor_acker`]).

mod quorum_ack_tracker;

pub use self::quorum_ack_tracker::{
    CursorAcker, ProgressWaiter, QuorumAckError, QuorumAckTracker, new_no_op_cursor_acker,
};

#[cfg(test)]
#[path = "../../../test/controller/lead/quorum_ack_tracker/mod.rs"]
mod tests;
