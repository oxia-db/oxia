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

//! What a [`LocalShard`](crate::LocalShard) serves: the traits of its callers, a file for each.
//!
//! | Trait | Who calls it | How |
//! |---|---|---|
//! | [`ShardWriter`](crate::ShardWriter) (`writer`) | a client | directly |
//! | [`ShardReader`](crate::ShardReader) (`reader`) | a client | directly |
//! | [`ShardSession`](crate::ShardSession) (`session`) | a client | directly |
//! | [`ShardControl`](crate::ShardControl) (`control`) | the coordinator | through the event loop, but for the status |
//! | [`ShardReplication`](crate::ShardReplication) (`replication`) | the leader of the shard, on another server | through the event loop |
//!
//! A call through the event loop is a [`ShardChange`](crate::change::ShardChange), which waits for its
//! turn. A direct one never
//! reaches the loop: it takes what the shard [publishes](crate::published), and goes on with that while
//! the shard changes.

mod control;
mod reader;
mod replication;
mod session;
mod writer;

pub use self::writer::MAX_WRITE_STREAM_PENDING_WRITES;
