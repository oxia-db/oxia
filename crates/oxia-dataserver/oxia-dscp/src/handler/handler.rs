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

//! The handlers of the calls of the coordinator to a shard, from
//! `internal_rpc_server.go`.

use buffa::{Message, MessageView};
use bytes::Bytes;
use oxia_dsdp::controller::shard_director::ShardDirector;
use oxia_dsdp::error::ShardError;
use oxia_dsdp::handler::public::decode_error;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_error::Status;
use oxia_proto::replication::{
    AddFollowerRequestView, AddFollowerResponse, BecomeLeaderRequestView, BecomeLeaderResponse,
    DeleteShardRequestView, DeleteShardResponse, FreezeShardRequestView, FreezeShardResponse,
    GetStatusRequestView, NewTermRequestView, RemoveObserverRequestView, RemoveObserverResponse,
};
use roble::Fs;

use super::messages::{
    get_status_response, leadership, new_follower, new_term_response, term_config,
};

#[cfg(test)]
#[path = "../test/handler/handler/mod.rs"]
mod tests;

/// Serves `NewTerm`: the shard, which it opens if no call did, takes the term.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn new_term<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = NewTermRequestView::decode_view(message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    tracing::info!(%namespace, shard = request.shard, term = request.term, "Received NewTerm request");
    let config = request.options.as_option().map(term_config);
    let shard = director.opened(request.shard)?;
    let head = shard.new_term(&namespace, request.term, config.as_ref());
    let head = head.await.inspect_err(|error| {
        tracing::warn!(shard = request.shard, term = request.term, %error, "NewTerm failed");
    })?;
    Ok(new_term_response(head).encode_to_bytes())
}

/// Serves `BecomeLeader`: the shard, which it opens if no call did, leads its term, unless
/// `client_gone` completes first: the coordinator cancelled the call.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn become_leader<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
    client_gone: impl Future<Output = ()>,
) -> Result<Bytes, Status> {
    let request = BecomeLeaderRequestView::decode_view(message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    tracing::info!(
        shard = request.shard,
        term = request.term,
        "Received BecomeLeader request"
    );
    let shard = director.opened(request.shard)?;
    // Go's leader waits for its followers with the context of the call
    let leadership = leadership(&request);
    let led = shard.become_leader(&namespace, &leadership, client_gone);
    led.await.inspect_err(|error| {
        tracing::warn!(shard = request.shard, term = request.term, %error, "BecomeLeader failed");
    })?;
    Ok(BecomeLeaderResponse::default().encode_to_bytes())
}

/// Serves `DeleteShard`: deletes the shard, and then has it leave its core with
/// `leave`, before the answer: the caller must have the director
/// [remove](ShardDirector::remove) it there. A call dropped in between leaves
/// a shard that refuses every call, so this one must run to its end.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn delete_shard<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
    leave: impl AsyncFnOnce(i64),
) -> Result<Bytes, Status> {
    let request = DeleteShardRequestView::decode_view(message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    let shard = director.opened(request.shard)?;
    shard.delete(&namespace, request.term).await?;
    leave(request.shard).await;
    Ok(DeleteShardResponse::default().encode_to_bytes())
}

/// Serves `AddFollower`: the leader of the shard replicates to one more
/// follower.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn add_follower<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = AddFollowerRequestView::decode_view(message).map_err(decode_error)?;
    let follower = String::from_utf8_lossy(request.follower_name);
    tracing::info!(shard = request.shard, term = request.term, %follower, "Received AddFollower request");
    let leader = director.leader(request.shard).inspect_err(|error| {
        tracing::warn!(shard = request.shard, %follower, %error, "AddFollower failed: could not get the shard");
    })?;
    leader.add_follower(&new_follower(&request)).await.inspect_err(|error| {
        tracing::warn!(shard = request.shard, term = request.term, %follower, %error, "AddFollower failed");
    })?;
    Ok(AddFollowerResponse::default().encode_to_bytes())
}

/// Serves `RemoveObserver`: the leader of the shard stops replicating to an
/// observer, the follower of a split child.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn remove_observer<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = RemoveObserverRequestView::decode_view(message).map_err(decode_error)?;
    let follower = String::from_utf8_lossy(request.follower_name);
    tracing::info!(
        shard = request.shard,
        term = request.term,
        %follower,
        target_shard = request.target_shard,
        "Received RemoveObserver request"
    );
    let leader = director.leader(request.shard).inspect_err(|error| {
        tracing::warn!(shard = request.shard, %follower, %error, "RemoveObserver failed: could not get the shard");
    })?;
    leader
        .remove_observer(request.term, &follower, request.target_shard)
        .await
        .inspect_err(|error| {
            tracing::warn!(shard = request.shard, term = request.term, %follower, %error, "RemoveObserver failed");
        })?;
    Ok(RemoveObserverResponse::default().encode_to_bytes())
}

/// Serves `FreezeShard`: the leader of the shard stops taking writes, or
/// takes them again.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn freeze_shard<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = FreezeShardRequestView::decode_view(message).map_err(decode_error)?;
    tracing::info!(
        shard = request.shard,
        term = request.term,
        frozen = request.frozen,
        "Received FreezeShard request"
    );
    let leader = director.leader(request.shard).inspect_err(|error| {
        tracing::warn!(shard = request.shard, %error, "FreezeShard failed: could not get the shard");
    })?;
    let head_offset = leader
        .freeze(request.term, request.frozen)
        .await
        .inspect_err(|error| {
            tracing::warn!(shard = request.shard, term = request.term, %error, "FreezeShard failed");
        })?;
    let response = FreezeShardResponse {
        head_offset,
        ..FreezeShardResponse::default()
    };
    Ok(response.encode_to_bytes())
}

/// Serves `GetStatus`: the status of the shard, whatever its role.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn get_status<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = GetStatusRequestView::decode_view(message).map_err(decode_error)?;
    let shard = director
        .leader(request.shard)
        .map_err(|error| match error {
            ShardError::NotLeader { .. } => ShardError::NotMember,
            error => error,
        })?;
    let status = shard.get_status().await?;
    Ok(get_status_response(status).encode_to_bytes())
}
