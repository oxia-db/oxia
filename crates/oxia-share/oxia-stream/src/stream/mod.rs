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

//! The frames of a call that the router passes to the shard of the call, and
//! back ([routing](../../../../../docs/rust/3-routing.md) §4, §8): the head
//! of the call, its request messages, the end of its request, or its cancel,
//! to the shard; its response messages, and its status, back; and the credit
//! that each side grants the other.
//!
//! A call that the router passes on is a stream with two ends: the router's,
//! [`CallerEnd`], on the core that accepted the call, and the shard's,
//! [`ShardEnd`], on the core that runs the shard, which may be the same one.
//! Each end reads its own half of the stream, which its core keeps in its
//! [`Streams`]: the frames that came for it, and the credit that it has.
//!
//! What an end passes to the other goes into the other's half: at once if
//! both are on one core, and else through the inbox of the other's core,
//! which then does the same. So the two cases run the same code, and the
//! cores share nothing but their inboxes.
//!
//! A router can be behind on where a shard runs
//! (its copy of the table of the shards): a core that gets a call for a shard that it
//! doesn't run opens no end for it, and sends the call back.
//!
//! The credit bounds what a stream holds, in its halves and in the inboxes.
//! The router reads a request message from the client only with the credit of
//! the shard, in messages, so that the others keep their window in HTTP/2 and
//! hold the client back. The shard sends a response only with the credit of
//! the router, in bytes, which the router grants as HTTP/2 takes the
//! responses: no message is copied, and no stream holds more than the credit
//! and a message.

mod caller_end;
mod shard_end;
mod stream;

pub use self::caller_end::CallerEnd;
pub use self::shard_end::ShardEnd;
pub use self::stream::{
    Cancelled, CoreId, Letter, Open, RESPONSE_CREDIT, Streams, ToCaller, ToShard, credit_of,
};

#[cfg(test)]
#[path = "../test/stream/mod.rs"]
mod tests;
