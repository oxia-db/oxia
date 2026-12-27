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

//! The state of a shard, [`ShardState`], in the role that it has in its term: no member of it, before
//! its first term, [`Fenced`](fenced::Fenced) between two leaders, a [`Follower`](follower::Follower)
//! of the leader of its term, or its [`Leader`](leader::Leader). `state` has what each change does to
//! each of them, as a table.
//!
//! In every state with a term, a worker [applies](apply_committed) what is committed. The
//! control loop of the [`Shard`](crate::Shard) has the state, and has it make the changes, one at a time.

pub(crate) mod apply_committed;
mod commit_offset;
pub(crate) mod fenced;
pub(crate) mod follower;
pub(crate) mod leader;
mod make_change;
mod state;
mod under_way;

pub(crate) use self::commit_offset::CommitOffset;
pub(crate) use self::make_change::EndedChange;
pub(crate) use self::state::{OpenFiles, Outcome, ShardState, now_millis};
pub(crate) use self::under_way::{Event, UnderWay, ended};
