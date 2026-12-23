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

//! The entry of the calls of the internal port to a shard.

use oxia_dscp::coordination_rpc_server::{
    add_follower, become_leader, delete_shard, freeze_shard, get_status, new_term, remove_observer,
};
use oxia_dsdp::controller::shard_director::ShardController;
use oxia_dsdp::public_rpc_server::ok;
use oxia_dsdp::replication_rpc_server::{replicate, send_snapshot, truncate};
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_error::{Code, Status};
use oxia_stream::stream::ShardEnd;
use roble::Fs;

/// Serves `stream`, a call of the internal port to the shard of `controller`.
pub(crate) async fn serve<F: Fs + 'static, R: ReplicationRpc + 'static>(
    controller: &ShardController<F, R>,
    stream: ShardEnd,
) {
    let status = match stream.head().method.name {
        "Replicate" => return replicate(controller, stream).await,
        "SendSnapshot" => return send_snapshot(controller, stream).await,
        "NewTerm" => new_term(controller, &stream).await,
        "Truncate" => truncate(controller, &stream).await,
        "DeleteShard" => delete_shard(controller, &stream).await,
        "BecomeLeader" => become_leader(controller, &stream).await,
        "AddFollower" => add_follower(controller, &stream).await,
        "GetStatus" => get_status(controller, &stream).await,
        "RemoveObserver" => remove_observer(controller, &stream).await,
        "FreezeShard" => freeze_shard(controller, &stream).await,
        name => Err(Status::new(
            Code::Unimplemented,
            format!("method {name} not implemented"),
        )),
    };
    stream.close(status.err().unwrap_or_else(ok));
}
