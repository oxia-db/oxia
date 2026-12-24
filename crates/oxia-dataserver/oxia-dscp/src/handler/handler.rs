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
use oxia_dsdp::error::DirectorError;
use oxia_dsdp::handler::public::decode_error;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_error::{ProtocolError, Status};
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

/// Serves `NewTerm`: the follower of the shard takes the term, or else its
/// leader, which it opens if it has none.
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
    let controller = director.opened(request.shard)?;
    controller.settle().await;
    // A new term starts on a new log, if the shard's failed
    controller
        .replace_failed(&namespace, config.as_ref())
        .await?;
    match controller.follower() {
        Ok(follower) => {
            let head = follower
                .new_term(request.term, config.as_ref())
                .await
                .inspect_err(|error| {
                    tracing::warn!(shard = request.shard, term = request.term, %error, "NewTerm of follower failed");
                })?;
            return Ok(new_term_response(head).encode_to_bytes());
        }
        Err(DirectorError::ShardNotMember { .. }) => {}
        Err(error) => return Err(error.into()),
    }
    let leader = controller
        .get_or_create_leader(&namespace, config.as_ref().and_then(|c| c.key_sorting))
        .await?;
    let head = leader
        .new_term(request.term, config.as_ref())
        .await
        .inspect_err(|error| {
            tracing::warn!(shard = request.shard, term = request.term, %error, "New term processing of leader failed");
        })?;
    Ok(new_term_response(head).encode_to_bytes())
}

/// Serves `BecomeLeader`: the leader of the shard, which it opens if it has
/// none, leads its term, unless `client_gone` completes first: the coordinator
/// cancelled the call.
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
    let controller = director.opened(request.shard)?;
    let leader = controller.get_or_create_leader(&namespace, None).await?;
    // Go's leader waits for its followers with the context of the call
    leader
        .become_leader(&leadership(&request), client_gone)
        .await
        .inspect_err(|error| {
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
    let controller = director.opened(request.shard)?;
    controller.delete_shard(&namespace, request.term).await?;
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
        tracing::warn!(shard = request.shard, %follower, %error, "AddFollower failed: could not get leader controller");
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
        tracing::warn!(shard = request.shard, %follower, %error, "RemoveObserver failed: could not get leader controller");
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
        tracing::warn!(shard = request.shard, %error, "FreezeShard failed: could not get leader controller");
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

/// Serves `GetStatus`: the status of the follower of the shard, or else of
/// its leader.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn get_status<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = GetStatusRequestView::decode_view(message).map_err(decode_error)?;
    let Some(controller) = director.get(request.shard) else {
        // The director closed, or the shard isn't on the core
        return Err(match director.leader(request.shard) {
            Err(ProtocolError::ResourceUnavailable) => ProtocolError::ResourceUnavailable.into(),
            _ => ProtocolError::NodeIsNotMember.into(),
        });
    };
    controller.settle().await;
    match controller.follower() {
        Ok(follower) => {
            let status = get_status_response(follower.get_status()?);
            return Ok(status.encode_to_bytes());
        }
        Err(DirectorError::ShardNotMember { .. }) => {}
        Err(error) => return Err(error.into()),
    }
    let leader = controller
        .leader()
        .map_err(|_| ProtocolError::NodeIsNotMember)?;
    let status = get_status_response(leader.get_status().await);
    Ok(status.encode_to_bytes())
}
