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

//! The state of a shard, [`ShardState`]: the role that it has in its term. Each change consumes the
//! one, and gives the next:
//!
//! - [`NotMember`](notmember::NotMember), before its first term. A new term fences it, and the
//!   snapshot of a leader has it follow that one;
//! - [`Fenced`](fenced::Fenced), between two leaders. `BecomeLeader` has it lead its term, and
//!   `Truncate`, `Replicate` or a snapshot has it follow the leader of it;
//! - [`Follower`](follower::Follower), which can lead its term too;
//! - [`Leader`](leader::Leader), which steps down for another leader of its term, and follows it.
//!
//! A later term fences any of them, and a deletion ends any of them. The [event loop](crate::event_loop)
//! has the state, and makes the changes, one at a time.

pub(crate) mod apply_committed;
mod commit_offset;
pub(crate) mod fenced;
pub(crate) mod follower;
pub(crate) mod leader;
mod notmember;
mod state;

pub(crate) use self::commit_offset::CommitOffset;
pub(crate) use self::state::{EndedChange, Outcome, ShardRole, ShardState};
