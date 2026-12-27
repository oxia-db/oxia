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

//! What a shard has on the disk of this member: its [`Log`](log::Log), and the database of its
//! [`Replica`](replica::Replica), which the log is applied to. The two [open](open()) and
//! [close](close()) together.
//!
//! They go from one role of the shard to the next. A role that writes to the log takes the two apart:
//! the log goes to its quorum, or to its upstream, which gives it back as the role ends. Both stay
//! open meanwhile: only a snapshot, or another sorting of the keys, replaces them.
//!
//! The database opens first, and closes last. The log opens after the last entry that the database
//! applied, and has it flushed before it trims.
//!
//! The two belong together, whenever the process dies: a snapshot that takes the place of the
//! database makes the log void as it does, and the next open removes it.

pub(crate) mod log;
pub(crate) mod replica;
mod storage;

pub(crate) use self::storage::{close, now_millis, open, recover};

#[cfg(test)]
pub(crate) use self::storage::tests;
