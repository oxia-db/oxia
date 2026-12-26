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

//! How the handler of a call runs, and what it streams.
//!
//! A handler runs on the task of its call, and is dropped as the client goes
//! away: one that reads ([`stream_replies`]), and one that has a shard change,
//! which goes on without it. One that has something left to do once the shard
//! answers runs on a task of its own, to its end: its answer comes back to the
//! call ([`run_to_end`]), or, for a stream, two channels join it to the call
//! ([`stream_apart`]).
//!
//! A read sends what it finds in [`Batches`].

mod batches;
mod handler;

use bytes::Bytes;
use oxia_shard::error::ShardError;

pub(crate) use self::batches::Batches;
pub(crate) use self::handler::{
    ReplyStream, TaskReplies, change, run_to_end, stream_apart, stream_replies,
};

/// Where a handler sends its replies: [`TaskReplies`] on the task of its call,
/// or [`Replies`](oxia_shard::rpc::Replies) on a task of its own.
pub(crate) trait ReplySink {
    /// Sends `message`, once there is room for it.
    ///
    /// # Errors
    ///
    /// [`ShardError::Cancelled`] once the client is gone.
    fn send(&self, message: impl Into<Bytes>) -> impl Future<Output = Result<(), ShardError>>;
}
