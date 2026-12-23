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

//! The shard that the router passes the calls to: its place in the table, and
//! the shard that the core's director keeps ([`ShardController`]), whose
//! handlers serve the calls. It goes away with the router: until then, it
//! makes of a [`ShardEnd`] what the handlers take.

use std::fmt;
use std::future::{pending, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use bytes::Bytes;
use oxia_dsapi::stream::{LocalClient, Replies, Requests};
use oxia_dscp::handler::{
    add_follower, become_leader, delete_shard, freeze_shard, get_status, new_term, remove_observer,
};
use oxia_dsdp::controller::shard_director::{ShardController, ShardDirector};
use oxia_dsdp::handler::public::{self, request, respond};
use oxia_dsdp::handler::replication::{replicate, send_snapshot, truncate};
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_error::{Code, ProtocolError, Status};
use oxia_stream::stream::{ShardEnd, ToShard};
use roble::Fs;
use tokio::sync::mpsc;

use super::shards::{Entry, Shard};

#[cfg(test)]
#[path = "../test/router/director.rs"]
mod tests;

/// The entries of a leader that wait for the log, besides those that the
/// follower has taken.
const ENTRIES_AHEAD: u32 = 64;

/// The chunks of a snapshot that wait, as [`ENTRIES_AHEAD`]: they are large.
const CHUNKS_AHEAD: u32 = 1;

/// A shard that the control thread placed on the core.
pub struct RoutedShard<F: Fs + 'static, R: ReplicationRpc + 'static> {
    director: Rc<ShardDirector<F, R>>,
    shard: i64,
    entry: Entry<Self>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> RoutedShard<F, R> {
    /// The shard `shard`, which `director` makes, and which leaves the table by
    /// `entry`.
    pub fn new(director: &Rc<ShardDirector<F, R>>, shard: i64, entry: Entry<Self>) -> Self {
        director.get_or_create(shard);
        RoutedShard {
            director: Rc::clone(director),
            shard,
            entry,
        }
    }

    /// The id of the shard.
    #[must_use]
    pub fn shard(&self) -> i64 {
        self.shard
    }

    /// The shard, as the director has it.
    ///
    /// # Errors
    ///
    /// [`ProtocolError::ResourceUnavailable`] once it was deleted.
    pub fn controller(&self) -> Result<Rc<ShardController<F, R>>, ProtocolError> {
        self.director.opened(self.shard)
    }

    /// Serves `stream`, a call of the internal port to the shard.
    async fn serve_internal(&self, stream: ShardEnd) {
        let director = &*self.director;
        let headers = &stream.head().metadata;
        let status = match stream.head().method.name {
            "Replicate" => {
                let handler = |requests, replies| replicate(director, headers, requests, replies);
                join(&stream, ENTRIES_AHEAD, handler).await
            }
            "SendSnapshot" => {
                let handler =
                    |requests, replies| send_snapshot(director, headers, requests, replies);
                join(&stream, CHUNKS_AHEAD, handler).await
            }
            "Truncate" => answer(&stream, async |m| truncate(director, m).await).await,
            "NewTerm" => answer(&stream, async |m| new_term(director, m).await).await,
            "BecomeLeader" => {
                let gone = async { while stream.next().await != ToShard::Cancel {} };
                answer(&stream, async |m| become_leader(director, m, gone).await).await
            }
            "DeleteShard" => {
                let leave = async |shard| {
                    // Before the control thread can place it here again
                    director.remove(shard);
                    self.entry.leave();
                };
                answer(&stream, async |m| delete_shard(director, m, leave).await).await
            }
            "AddFollower" => answer(&stream, async |m| add_follower(director, m).await).await,
            "RemoveObserver" => answer(&stream, async |m| remove_observer(director, m).await).await,
            "FreezeShard" => answer(&stream, async |m| freeze_shard(director, m).await).await,
            "GetStatus" => answer(&stream, async |m| get_status(director, m).await).await,
            name => Err(Status::new(
                Code::Unimplemented,
                format!("method {name} not implemented"),
            )),
        };
        stream.close(status.err().unwrap_or_else(public::ok));
    }
}

/// Answers the unary call of `stream` with what `handler` returns for its
/// request, if its client is still there to send one.
async fn answer(
    stream: &ShardEnd,
    handler: impl AsyncFnOnce(&[u8]) -> Result<Bytes, Status>,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    respond(stream, handler(&message).await?).await
}

/// Joins `stream` to the handler that `handler` starts, until it ends, and
/// returns its status: gives it the messages of the client, of which `ahead`
/// can be on their way, and sends its replies. The handler runs to its end, even
/// once the client is gone.
async fn join<F: Future<Output = Result<(), Status>>>(
    stream: &ShardEnd,
    ahead: u32,
    handler: impl FnOnce(Requests, Replies) -> F,
) -> Result<(), Status> {
    let (client, requests, replies) = LocalClient::open(1);
    let mut handler = pin!(handler(requests, replies));
    let mut passing = pin!(pass(stream, ahead, client));
    let mut passed = false;
    let status = poll_fn(|cx| {
        passed = passed || passing.as_mut().poll(cx).is_ready();
        handler.as_mut().poll(cx)
    })
    .await;
    if !passed {
        // The replies that the handler sent before its status go first
        passing.await;
    }
    status
}

/// Passes the messages between `stream` and `client`, until the handler has
/// ended and its replies are sent, or the client of `stream` is gone.
async fn pass(stream: &ShardEnd, ahead: u32, client: LocalClient) {
    // Holds `ahead` messages at most: each gives its credit back as it leaves
    let (taken, mut waiting) = mpsc::unbounded_channel();
    let mut taking = pin!(async {
        stream.grant(ahead);
        loop {
            let message = match stream.next().await {
                ToShard::Message(message) => Some(message),
                ToShard::HalfClose => None,
                ToShard::Cancel => return,
            };
            let _ = taken.send(message);
        }
    });
    let mut giving = pin!(async {
        while let Some(Some(message)) = waiting.recv().await {
            client.send(message).await;
            stream.grant(1);
        }
        client.finish().await;
        pending::<()>().await;
    });
    let mut replying = pin!(async {
        while let Some(reply) = client.next().await {
            if stream.send(reply).await.is_err() {
                return;
            }
        }
    });
    poll_fn(|cx| {
        let _ = giving.as_mut().poll(cx);
        if taking.as_mut().poll(cx).is_ready() {
            return Poll::Ready(());
        }
        replying.as_mut().poll(cx)
    })
    .await;
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Shard for RoutedShard<F, R> {
    fn open(self: Rc<Self>, stream: ShardEnd) {
        let controller = match self.controller() {
            Ok(controller) => controller,
            Err(error) => return stream.close(error.into()),
        };
        let runtime = controller.runtime().clone();
        runtime
            .spawn(async move {
                if stream.head().method.service.starts_with("replication.") {
                    self.serve_internal(stream).await;
                } else {
                    public::serve(&controller, stream).await;
                }
            })
            .detach();
    }

    async fn close(self: Rc<Self>) {
        if let Ok(controller) = self.controller() {
            controller.close_controller().await;
        }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> fmt::Debug for RoutedShard<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RoutedShard")
            .field("shard", &self.shard)
            .finish_non_exhaustive()
    }
}
