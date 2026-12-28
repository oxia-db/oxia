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

//! The state of a shard, [`ShardState`], in the role that it has in its term: a
//! [`NotMember`](notmember::NotMember) before its first term, [`Fenced`](fenced::Fenced) between two
//! leaders, a [`Follower`](follower::Follower) of the leader of its term, or its
//! [`Leader`](leader::Leader). Each says what it does with each change of
//! the shard, by the traits of the calls. `state` has them all, as a table.
//!
//! In every state with a term, a worker [applies](apply_committed) what is committed. The
//! [`Shard`](crate::Shard) has the state, which its changes call, one at a time, and which has the shard
//! become the next one.

pub(crate) mod apply_committed;
mod commit_offset;
pub(crate) mod fenced;
pub(crate) mod follower;
pub(crate) mod leader;
pub(crate) mod notmember;
mod state;
mod storage;

pub(crate) use self::commit_offset::CommitOffset;
pub(crate) use self::fenced::fence;
pub(crate) use self::state::{ShardLifecycle, ShardState, delete, now_millis};
pub(crate) use self::storage::Storage;
