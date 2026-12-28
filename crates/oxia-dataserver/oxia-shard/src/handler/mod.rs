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

//! What a [`Shard`](crate::Shard) serves: the traits of its callers, a file for each.
//!
//! | Trait | Who calls it | How |
//! |---|---|---|
//! | [`ShardWriter`](crate::ShardWriter) (`writer`) | a client | directly |
//! | [`ShardReader`](crate::ShardReader) (`reader`) | a client | directly |
//! | [`ShardSession`](crate::ShardSession) (`session`) | a client | directly |
//! | [`ShardControl`](crate::ShardControl) (`control`) | the coordinator | in turn, but for the status |
//! | [`ShardReplication`](crate::ShardReplication) (`replication`) | the leader of the shard, on another server | in turn |
//!
//! A call that changes the shard says each of its steps itself, in a task of the shard, which goes on to its
//! end also if the caller goes away. It takes the `control`, which orders the changes, then
//! [takes](crate::Shard::take) the state, for which the files open if they aren't open, has it
//! [change](crate::state::State), and [puts](crate::Shard::put) the next one in its place. A call that only
//! a leader takes uses [what that has](crate::Shard::leader_in), and leaves the state where it is. A direct
//! call doesn't wait: it takes what the leader [serves](crate::Shard::leader), and goes on with that while
//! the shard changes.

mod control;
mod reader;
mod replication;
mod session;
mod writer;

pub use self::writer::MAX_WRITE_STREAM_PENDING_WRITES;
