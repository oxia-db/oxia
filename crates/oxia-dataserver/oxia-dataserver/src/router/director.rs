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

//! The shard that the router passes the calls to: the slot of the data plane
//! ([`ShardController`]), which serves the calls of the clients, while the
//! internal port's go to the control plane or to the data plane by their
//! method; and the entry that it leaves the table by.

use std::rc::Rc;

use oxia_dscp::handler::{
    add_follower, become_leader, delete_shard, freeze_shard, get_status, new_term, remove_observer,
};
use oxia_dsdp::controller::shard_director::{ShardController, TableEntry};
use oxia_dsdp::handler::public;
use oxia_dsdp::handler::replication::{replicate, send_snapshot, truncate};
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_error::{Code, Status};
use oxia_stream::stream::ShardEnd;
use roble::Fs;

use super::shards::{Entry, Shard};

#[cfg(test)]
#[path = "../test/router/director.rs"]
mod tests;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Shard for ShardController<F, R> {
    fn open(self: Rc<Self>, stream: ShardEnd) {
        let runtime = self.runtime().clone();
        runtime
            .spawn(async move {
                if stream.head().method.service.starts_with("replication.") {
                    serve_internal(&self, stream).await;
                } else {
                    public::serve(&self, stream).await;
                }
            })
            .detach();
    }

    async fn close(self: Rc<Self>) {
        self.close_controller().await;
    }
}

impl<S: 'static> TableEntry for Entry<S> {
    fn leave(self: Box<Self>) {
        Entry::leave(*self);
    }
}

/// Serves `stream`, a call of the internal port to the shard of `director`.
async fn serve_internal<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardController<F, R>,
    stream: ShardEnd,
) {
    let status = match stream.head().method.name {
        "Replicate" => return replicate(director, stream).await,
        "SendSnapshot" => return send_snapshot(director, stream).await,
        "NewTerm" => new_term(director, &stream).await,
        "Truncate" => truncate(director, &stream).await,
        "DeleteShard" => delete_shard(director, &stream).await,
        "BecomeLeader" => become_leader(director, &stream).await,
        "AddFollower" => add_follower(director, &stream).await,
        "GetStatus" => get_status(director, &stream).await,
        "RemoveObserver" => remove_observer(director, &stream).await,
        "FreezeShard" => freeze_shard(director, &stream).await,
        name => Err(Status::new(
            Code::Unimplemented,
            format!("method {name} not implemented"),
        )),
    };
    stream.close(status.err().unwrap_or_else(public::ok));
}
