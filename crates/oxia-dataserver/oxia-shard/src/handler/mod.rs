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

//! What a [`LocalShard`](crate::LocalShard) serves, by who calls it:
//!
//! - a client (`client`), with [`ShardWriter`](crate::ShardWriter),
//!   [`ShardReader`](crate::ShardReader) and [`ShardSession`](crate::ShardSession). These calls pass
//!   by the event loop: they take what the leader [publishes](crate::published), and go on with it
//!   while the shard changes;
//! - the coordinator (`coordination`), with [`ShardControl`](crate::ShardControl). They are messages
//!   to the event loop, but for the status, which is what the shard publishes too;
//! - the leader of the shard, on another server (`replication`), with
//!   [`ShardReplication`](crate::ShardReplication). They are messages to the event loop.

mod client;
mod coordination;
mod replication;

pub use self::client::MAX_WRITE_STREAM_PENDING_WRITES;
