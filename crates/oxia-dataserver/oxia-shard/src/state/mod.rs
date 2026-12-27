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

//! The state of a shard, in the role that it has in its term.
//!
//! In every state with a term, a worker [applies](apply_committed) what is committed.

pub(crate) mod apply_committed;
mod commit_offset;
mod follower;
pub(crate) mod leader;
mod state;

pub(crate) use self::commit_offset::CommitOffset;
#[allow(unused_imports, reason = "the next parts of the state use them")]
pub(crate) use self::state::{OpenFiles, now_millis};
