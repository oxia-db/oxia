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
use grpc_compio::server::SlotContext;
use oxia_dsdp::controller::shard_director::{DirectorError, ShardController};
use oxia_dsdp::handler::public::{decode_error, request, respond};
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_dsdp::slots::DataSlot;
use oxia_error::{ProtocolError, Status};
use oxia_proto::replication::{
    AddFollowerRequestView, AddFollowerResponse, BecomeLeaderRequestView, BecomeLeaderResponse,
    DeleteShardRequestView, DeleteShardResponse, FreezeShardRequestView, FreezeShardResponse,
    GetStatusRequestView, NewTermRequestView, RemoveObserverRequestView, RemoveObserverResponse,
};
use oxia_stream::stream::{ShardEnd, ToShard};
use roble::Fs;

use super::messages::{
    to_get_status_response, to_leadership, to_new_follower, to_new_term_response, to_term_config,
};
use crate::slots::Data;

/// Serves `NewTerm`: the follower of the shard takes the term, or else its
/// leader, which it opens if it has none.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn new_term<F: Fs + 'static, R: ReplicationRpc + 'static>(
    controller: &ShardController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = NewTermRequestView::decode_view(&message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    tracing::info!(%namespace, shard = request.shard, term = request.term, "Received NewTerm request");
    let config = request.options.as_option().map(to_term_config);
    controller.settle().await;
    match controller.follower() {
        Ok(follower) => {
            let head = follower
                .new_term(request.term, config.as_ref())
                .await
                .inspect_err(|error| {
                    tracing::warn!(shard = request.shard, term = request.term, %error, "NewTerm of follower failed");
                })?;
            return respond(stream, to_new_term_response(head).encode_to_vec()).await;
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
    respond(stream, to_new_term_response(head).encode_to_vec()).await
}

/// Serves `BecomeLeader`: the leader of the shard, which it opens if it has
/// none, leads its term, until the coordinator cancels the call.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn become_leader<F: Fs + 'static, R: ReplicationRpc + 'static>(
    controller: &ShardController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = BecomeLeaderRequestView::decode_view(&message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    tracing::info!(
        shard = request.shard,
        term = request.term,
        "Received BecomeLeader request"
    );
    let leader = controller.get_or_create_leader(&namespace, None).await?;
    // Go's leader waits for its followers with the context of the call
    let cancel = async { while !matches!(stream.next().await, ToShard::Cancel) {} };
    leader
        .become_leader(&to_leadership(&request), cancel)
        .await
        .inspect_err(|error| {
            tracing::warn!(shard = request.shard, term = request.term, %error, "BecomeLeader failed");
        })?;
    respond(stream, BecomeLeaderResponse::default().encode_to_vec()).await
}

/// Serves `DeleteShard`: deletes the shard, which then leaves its slot.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn delete_shard<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot_ctx: &SlotContext<Data<F, R>>,
    controller: &ShardController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = DeleteShardRequestView::decode_view(&message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    controller.delete_shard(&namespace, request.term).await?;
    DataSlot::release_shard(slot_ctx, controller.shard()).await;
    respond(stream, DeleteShardResponse::default().encode_to_vec()).await
}

/// Serves `AddFollower`: the leader of the shard replicates to one more
/// follower.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn add_follower<F: Fs + 'static, R: ReplicationRpc + 'static>(
    controller: &ShardController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = AddFollowerRequestView::decode_view(&message).map_err(decode_error)?;
    let follower = String::from_utf8_lossy(request.follower_name);
    tracing::info!(shard = request.shard, term = request.term, %follower, "Received AddFollower request");
    let leader = controller.leader().inspect_err(|error| {
        tracing::warn!(shard = request.shard, %follower, %error, "AddFollower failed: could not get leader controller");
    })?;
    leader.add_follower(&to_new_follower(&request)).await.inspect_err(|error| {
        tracing::warn!(shard = request.shard, term = request.term, %follower, %error, "AddFollower failed");
    })?;
    respond(stream, AddFollowerResponse::default().encode_to_vec()).await
}

/// Serves `RemoveObserver`: the leader of the shard stops replicating to an
/// observer, the follower of a split child.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn remove_observer<F: Fs + 'static, R: ReplicationRpc + 'static>(
    controller: &ShardController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = RemoveObserverRequestView::decode_view(&message).map_err(decode_error)?;
    let follower = String::from_utf8_lossy(request.follower_name);
    tracing::info!(
        shard = request.shard,
        term = request.term,
        %follower,
        target_shard = request.target_shard,
        "Received RemoveObserver request"
    );
    let leader = controller.leader().inspect_err(|error| {
        tracing::warn!(shard = request.shard, %follower, %error, "RemoveObserver failed: could not get leader controller");
    })?;
    leader
        .remove_observer(request.term, &follower, request.target_shard)
        .await
        .inspect_err(|error| {
            tracing::warn!(shard = request.shard, term = request.term, %follower, %error, "RemoveObserver failed");
        })?;
    respond(stream, RemoveObserverResponse::default().encode_to_vec()).await
}

/// Serves `FreezeShard`: the leader of the shard stops taking writes, or
/// takes them again.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn freeze_shard<F: Fs + 'static, R: ReplicationRpc + 'static>(
    controller: &ShardController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = FreezeShardRequestView::decode_view(&message).map_err(decode_error)?;
    tracing::info!(
        shard = request.shard,
        term = request.term,
        frozen = request.frozen,
        "Received FreezeShard request"
    );
    let leader = controller.leader().inspect_err(|error| {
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
    respond(stream, response.encode_to_vec()).await
}

/// Serves `GetStatus`: the status of the follower of the shard, or else of
/// its leader.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn get_status<F: Fs + 'static, R: ReplicationRpc + 'static>(
    controller: &ShardController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    GetStatusRequestView::decode_view(&message).map_err(decode_error)?;
    controller.settle().await;
    match controller.follower() {
        Ok(follower) => {
            let status = to_get_status_response(follower.get_status()?);
            return respond(stream, status.encode_to_vec()).await;
        }
        Err(DirectorError::ShardNotMember { .. }) => {}
        Err(error) => return Err(error.into()),
    }
    let leader = controller
        .leader()
        .map_err(|_| ProtocolError::NodeIsNotMember)?;
    let status = to_get_status_response(leader.get_status().await);
    respond(stream, status.encode_to_vec()).await
}

#[cfg(test)]
#[path = "../test/handler/handler/mod.rs"]
mod tests;
