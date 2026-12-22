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

//! The cursor of a follower on the leader's log, from `follower_cursor.go`.
//!
//! A follower that is empty, or behind the first entry of the log, gets a
//! snapshot of the leader's database first.
//!
//! The cursor of an observer, such as a member of a split child, doesn't count
//! for the commit offset, and seeds the observer with a snapshot.
//!
//! A cursor records the snapshots that it sends, as Go's does: under
//! `oxia_server_snapshots_*`, or `oxia_server_observer_snapshots_*` for an
//! observer.

mod cursor;
mod follower_cursor;

pub use self::follower_cursor::{CursorError, FollowerCursor, HOLD_BACK_COMMIT_ADVERTISEMENT};

#[cfg(test)]
#[path = "../../../test/controller/lead/follower_cursor/mod.rs"]
mod tests;
