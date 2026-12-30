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
//! | [`ShardControl`](crate::ShardControl) (`control`) | the coordinator | in turn, if it changes the shard |
//! | [`ShardReplication`](crate::ShardReplication) (`replication`) | a leader on another server | in turn |
//!
//! A call that changes the shard runs on the task of its caller, who has it go on to its end, and the shard
//! tracks it. It takes the `control`, which orders the changes, then calls the [state](crate::Shard::state) of the
//! shard, for which the files open if they aren't open. That returns the next one, which the shard
//! [goes on](crate::Shard::change_state) with. A direct call doesn't wait: it goes to the state that the shard
//! has [now](crate::Shard::current), and goes on with that while the shard changes. So do the calls of the
//! coordinator that only a leader takes. A snapshot loads beside the others, and takes the `control`
//! only once it is whole.

mod control;
mod reader;
mod replication;
mod session;
mod writer;
