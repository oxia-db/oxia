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

//! How the handler of a gRPC call runs, and how the messages of its client and its replies reach it.
//!
//! - A handler that only replies runs on the task of its call, and is dropped as the client goes
//!   away ([`stream_replies`]). It sends its replies one at a time ([`TaskReplies`]), and what it
//!   finds in [`Batches`].
//! - One that has something left to do once its client is gone runs on a task of its own, to its end
//!   ([`stream_apart`]). Two channels join it to the call: the [`Requests`] of the client, and the
//!   [`Replies`]. Either tells it that the client is gone, with [`ClientGone`].
//!
//! Both give the call a [`ReplyStream`], which has the replies and then the status.

mod batches;
mod channel;
mod error;
mod reply;

pub use self::batches::Batches;
#[cfg(any(test, feature = "test-util"))]
pub use self::channel::LocalClient;
pub use self::channel::{Replies, Requests};
pub use self::error::ClientGone;
pub use self::reply::{REPLIES, ReplyStream, TaskReplies, stream_apart, stream_replies};
