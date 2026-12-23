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
//! The calls that a data server serves on the slot of their shard
//! The shard that a data slot passes the calls to: the controller of the data
//! plane ([`ShardController`]), which serves the calls of the clients, while
//! the internal port's go to the control plane or to the data plane by their
//! method ([`internal_rpc_server`]).

use std::rc::Rc;

use oxia_dsdp::controller::shard_director::ShardController;
use oxia_dsdp::public_rpc_server;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_stream::stream::ShardEnd;
use roble::Fs;

use super::shards::Shard;
use crate::internal_rpc_server;

#[cfg(test)]
#[path = "../test/slots/controller.rs"]
mod tests;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Shard for ShardController<F, R> {
    /// On a task of its own, which outlives the call: a client that goes away
    /// doesn't stop a change of the shard halfway.
    fn open(self: Rc<Self>, stream: ShardEnd) {
        let runtime = self.runtime().clone();
        runtime
            .spawn(async move {
                if stream.head().method.service.starts_with("replication.") {
                    internal_rpc_server::serve(&self, stream).await;
                } else {
                    public_rpc_server::serve(&self, stream).await;
                }
            })
            .detach();
    }

    async fn close(self: Rc<Self>) {
        self.close_controller().await;
    }
}
