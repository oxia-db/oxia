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
//! The shard's end of a call ([routing](../../../../../docs/rust/3-routing.md)
//! §4, §8). grpc-compio brings a call to the slot that runs its shard, and
//! [`serve`] gives the shard a [`ShardEnd`], which reads the request messages
//! and sends the responses of the call itself: nothing is copied or queued in
//! between.
//!
//! The task that serves the call isn't the call's: a client that goes away
//! ends the call, and the shard reads [`Cancel`](ToShard::Cancel), so that it
//! finishes or undoes what it started.
//!
//! The shard reads a request message only once it has granted credit for it,
//! in messages, so that the others keep their window in HTTP/2 and hold the
//! client back. A response waits for the room that HTTP/2 has.

#[cfg(any(test, feature = "test-util"))]
mod caller_end;
mod shard_end;
mod stream;

#[cfg(any(test, feature = "test-util"))]
pub use self::caller_end::{CallerEnd, RESPONSE_CREDIT, ToCaller, credit_of, open};
pub use self::shard_end::{ShardEnd, serve};
pub use self::stream::{Cancelled, Open, ToShard};
