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

//! This member's copy of a shard, whatever its role, the [`Replica`]:
//!
//! - it has the log and the database, its [`Storage`], which outlive it: the next role makes another
//!   replica of them;
//! - its task applies the committed entries of the log to the database, one at a time and in their
//!   order, as [`Applying`] does;
//! - on a leader, it answers each proposal with what its entry did.
//!
//! The log is a [`fanwal::Log`] in the format of the Go WAL ([`fanwal::Format::V1`]), so that
//! the files stay byte for byte those of Go, and every shard can go back to the Go server. It
//! trims up to the applied offset by itself, and never drops an entry up to the committed one,
//! which it reads in its [`Offsets`].

mod applying;
mod log;
mod offsets;
mod replica;
mod storage;

pub(crate) use self::applying::{Answer, Answers, Applying};
pub(crate) use self::log::delete_log;
pub(crate) use self::offsets::{Offsets, to_offset};
pub(crate) use self::replica::Replica;
pub(crate) use self::storage::Storage;

// The fixtures of the logs, which the tests of other modules use
#[cfg(any(test, feature = "test-util"))]
pub use self::log::tests;
// The storages that the tests of a shard's parts run on
#[cfg(test)]
pub(crate) use self::storage::tests::{entry_id, open_in, open_storage};
