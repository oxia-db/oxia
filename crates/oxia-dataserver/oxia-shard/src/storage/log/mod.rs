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

//! The log of a shard. As the [database](oxia_db), it has one owner, which alone changes it, and
//! anyone can read it:
//!
//! - who has the [`Log`] appends the entries to it, and drops what the leader of a new term doesn't
//!   have. It goes from one role of the shard to the next, with the database, and with what is
//!   committed of it ([storage](crate::storage)). The quorum of a leader has it, or the worker of a follower's
//!   stream. In the other roles, nobody appends to it;
//! - everyone else has a [`LogReader`]: the [worker](crate::state::apply_committed) that applies
//!   the entries, and the streams that send them to the other members. Each follows the log with a
//!   cursor of its own, so a slow one only falls behind by itself.
//!
//! Three offsets tell how far it is. The first goes back only as the leader of a new term truncates
//! the log, and the others never do:
//!
//! - `durable_offset`: the entries up to it are on the disk of this member. The log moves it, and a
//!   cursor waits there for the next one;
//! - the [commit offset](crate::state::CommitOffset): a majority holds the entries up to it, and
//!   this member too. The state of the shard has it, and moves it. The log watches it, and never
//!   drops them;
//! - `applied_offset`: the entries up to it are in the database. The worker moves it, and the log
//!   trims up to it by itself, once it had the database flushed (`hooks`).
//!
//! Behind both is a [`fanwal::Log`], in the format of the Go WAL ([`fanwal::Format::V1`]), so that
//! the files stay byte for byte those of Go, and every shard can go back to the Go server.

mod hooks;
mod log;
mod offsets;
mod reader;

pub(crate) use self::log::Log;
pub(crate) use self::offsets::{WatchedOffset, to_offset};
pub(crate) use self::reader::LogReader;

// The fixtures of the logs, which the tests of other modules use
#[cfg(any(test, feature = "test-util"))]
pub use self::log::tests;
