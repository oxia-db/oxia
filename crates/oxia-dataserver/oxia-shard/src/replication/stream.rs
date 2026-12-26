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

//! The two ends of a call that a task of its own serves, such as the stream of a leader to its
//! follower: the messages of its client, and the replies to it. Two channels join them to the
//! call.

#[cfg(any(test, feature = "test-util"))]
use std::cell::RefCell;
#[cfg(any(test, feature = "test-util"))]
use std::future::poll_fn;

use bytes::Bytes;
use tokio::sync::mpsc;

use crate::error::ShardError;

/// A stream of the leader of a shard: what it sends, and the replies to it.
#[derive(Debug)]
pub(crate) struct Stream {
    pub(crate) requests: Requests,
    pub(crate) replies: Replies,
}

/// The messages that a client streams to a task: the bytes of the wire, or the
/// messages `T` that they were decoded to.
#[derive(Debug)]
pub struct Requests<T = Bytes>(mpsc::Receiver<Option<T>>);

impl<T> Requests<T> {
    /// The messages that `messages` passes: None once the client has sent them all. Its other
    /// end stays until the client is gone.
    #[must_use]
    pub fn new(messages: mpsc::Receiver<Option<T>>) -> Self {
        Requests(messages)
    }

    /// The next message, or None once the client has sent them all. After
    /// that, it waits until the client is gone.
    ///
    /// # Errors
    ///
    /// [`ShardError::Cancelled`] once the client is gone.
    pub async fn next(&mut self) -> Result<Option<T>, ShardError> {
        self.0.recv().await.ok_or(ShardError::Cancelled)
    }
}

/// The messages that a task streams to its client. Their stream ends once it drops them.
#[derive(Debug, Clone)]
pub struct Replies(mpsc::Sender<Bytes>);

impl Replies {
    /// The replies that `replies` passes to the client, until it drops the other end.
    #[must_use]
    pub fn new(replies: mpsc::Sender<Bytes>) -> Self {
        Replies(replies)
    }

    /// Sends `message`, once there is room for it.
    ///
    /// # Errors
    ///
    /// [`ShardError::Cancelled`] once the client is gone.
    pub async fn send(&self, message: impl Into<Bytes>) -> Result<(), ShardError> {
        self.reserve().await?.send(message.into());
        Ok(())
    }

    /// Waits until there is room for a message, and takes it: the message can be made then. Dropped,
    /// it takes none.
    ///
    /// # Errors
    ///
    /// [`ShardError::Cancelled`] once the client is gone.
    pub(crate) async fn reserve(&self) -> Result<mpsc::Permit<'_, Bytes>, ShardError> {
        self.0.reserve().await.map_err(|_| ShardError::Cancelled)
    }

    /// Waits until the client is gone.
    pub async fn client_gone(&self) {
        self.0.closed().await;
    }
}

/// The client of a call that a test makes to a handler without a gRPC server.
/// Dropped, the client is gone.
#[cfg(any(test, feature = "test-util"))]
#[derive(Debug)]
pub struct LocalClient {
    requests: mpsc::Sender<Option<Bytes>>,
    replies: RefCell<mpsc::Receiver<Bytes>>,
}

#[cfg(any(test, feature = "test-util"))]
impl LocalClient {
    /// Opens a call, in which `ahead` requests wait for the handler, and as
    /// many replies for the client.
    #[must_use]
    pub fn open(ahead: usize) -> (LocalClient, Requests, Replies) {
        let (requests, taken) = mpsc::channel(ahead);
        let (replies, received) = mpsc::channel(ahead);
        let client = LocalClient {
            requests,
            replies: received.into(),
        };
        (client, Requests::new(taken), Replies::new(replies))
    }

    /// Sends `message`, once there is room for it. The handler may have ended.
    pub async fn send(&self, message: impl Into<Bytes>) {
        let _ = self.requests.send(Some(message.into())).await;
    }

    /// Ends the requests, once there is room for it.
    pub async fn finish(&self) {
        let _ = self.requests.send(None).await;
    }

    /// The next reply, or None once the handler has returned.
    pub async fn next(&self) -> Option<Bytes> {
        poll_fn(|cx| self.replies.borrow_mut().poll_recv(cx)).await
    }
}

#[cfg(test)]
#[path = "../test/replication/stream.rs"]
mod tests;
