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
use std::rc::Rc;

use bytes::Bytes;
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

use super::shards::{Entry, Shard};

#[cfg(test)]
#[path = "../test/router/director.rs"]
mod tests;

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

    /// Serves `stream`, a call of the internal port to the shard, which is
    /// `controller`.
    async fn serve_internal(&self, controller: &ShardController<F, R>, stream: ShardEnd) {
        let director = &*self.director;
        let status = match stream.head().method.name {
            "Replicate" => return replicate(controller, stream).await,
            "SendSnapshot" => return send_snapshot(controller, stream).await,
            "Truncate" => truncate(controller, &stream).await,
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
                    self.serve_internal(&controller, stream).await;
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
