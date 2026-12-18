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

//! The calls of the internal port that are for a shard, from
//! `internal_rpc_server.go`: those of the coordinator, and those of the
//! leaders of other servers. The router has answered the others.

use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;

use buffa::{Message, MessageView};
use bytes::Bytes;
use oxia_common::constant::METADATA_NAMESPACE;
use oxia_common::constant::ProtocolError;
use oxia_common::rpc::grpc::{Code, Status};
use oxia_proto::replication::{
    AddFollowerRequestView, AddFollowerResponse, BecomeLeaderRequestView, BecomeLeaderResponse,
    DeleteShardRequestView, FreezeShardRequestView, GetStatusRequestView, NewTermRequestView,
    RemoveObserverRequestView, TruncateRequestView,
};
use roble::Fs;

use crate::controller::follow::follower_controller::{FollowerController, FollowerError};
use crate::controller::shards_director::{DirectorError, ShardDirector};
use crate::router::metadata::{read_split_hash_range, read_split_parent_hash_range};
use crate::router::stream::{ShardEnd, ToShard};
use crate::rpc::rpc_provider::ReplicationRpc;

/// Serves `stream`, a call of the internal port to the shard of `director`.
pub(crate) async fn serve<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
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
    stream.close(status.err().unwrap_or_else(ok));
}

async fn new_term<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = NewTermRequestView::decode_view(&message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    tracing::info!(%namespace, shard = request.shard, term = request.term, "Received NewTerm request");
    director.settle().await;
    match director.get_follower() {
        Ok(follower) => {
            let response = follower.new_term(&request).await.inspect_err(|error| {
                tracing::warn!(shard = request.shard, term = request.term, %error, "NewTerm of follower failed");
            })?;
            return respond(stream, response.encode_to_vec()).await;
        }
        Err(DirectorError::ShardNotMember { .. }) => {}
        Err(error) => return Err(error.into()),
    }
    let leader = director
        .get_or_create_leader(&namespace, request.options.as_option())
        .await?;
    let response = leader.new_term(&request).await.inspect_err(|error| {
        tracing::warn!(shard = request.shard, term = request.term, %error, "New term processing of leader failed");
    })?;
    respond(stream, response.encode_to_vec()).await
}

async fn become_leader<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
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
    let leader = director.get_or_create_leader(&namespace, None).await?;
    // Go's leader waits for its followers with the context of the call
    let Some(led) = until_cancelled(stream, leader.become_leader(&request)).await else {
        return Err(cancelled());
    };
    led.inspect_err(|error| {
        tracing::warn!(shard = request.shard, term = request.term, %error, "BecomeLeader failed");
    })?;
    respond(stream, BecomeLeaderResponse::default().encode_to_vec()).await
}

async fn truncate<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = TruncateRequestView::decode_view(&message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    tracing::info!(%namespace, shard = request.shard, term = request.term, "Received Truncate request");
    let follower = director
        .get_or_create_follower(&namespace, request.term, None)
        .await
        .inspect_err(|error| {
            tracing::warn!(shard = request.shard, %error, "Truncate failed: could not get follower controller");
        })?;
    let response = follower.truncate(&request).await.inspect_err(|error| {
        tracing::warn!(shard = request.shard, term = request.term, %error, "Truncate failed");
    })?;
    respond(stream, response.encode_to_vec()).await
}

/// Serves `Replicate`: the follower answers the stream and closes it. The
/// split headers of an observer make the follower a member of a split child.
async fn replicate<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    stream: ShardEnd,
) {
    let shard = director.shard();
    let term = stream.head().term.unwrap_or(-1);
    let namespace = match header(&stream, METADATA_NAMESPACE) {
        Ok(namespace) => namespace,
        Err(status) => return stream.close(status),
    };
    tracing::info!(%namespace, shard, "Received Replicate request");
    let follower = match director
        .get_or_create_follower(&namespace, term, None)
        .await
    {
        Ok(follower) => follower,
        Err(error) => {
            tracing::warn!(%namespace, shard, %error, "Replicate failed: could not get follower controller");
            return stream.close(error.into());
        }
    };
    if let Err(status) = set_split_hash_range(&follower, &stream, term).await {
        return stream.close(status);
    }
    if let Err(error) = follower.append_entries(stream, term).await
        && !matches!(error, FollowerError::Canceled)
    {
        tracing::warn!(%namespace, shard, %error, "Replicate failed");
    }
}

/// Serves `SendSnapshot`: the follower answers the stream and closes it.
async fn send_snapshot<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    stream: ShardEnd,
) {
    let shard = director.shard();
    let term = stream.head().term.unwrap_or(-1);
    let namespace = match header(&stream, METADATA_NAMESPACE) {
        Ok(namespace) => namespace,
        Err(status) => return stream.close(status),
    };
    tracing::info!(%namespace, shard, term, "Received SendSnapshot request");
    let follower = match director
        .get_or_create_follower(&namespace, term, None)
        .await
    {
        Ok(follower) => follower,
        Err(error) => {
            tracing::warn!(%namespace, shard, term, %error, "SendSnapshot failed: could not get follower controller");
            return stream.close(error.into());
        }
    };
    // The child filters its snapshot, and its entries, to the range
    if let Err(status) = set_split_hash_range(&follower, &stream, term).await {
        return stream.close(status);
    }
    if let Err(error) = follower.install_snapshot(stream).await {
        tracing::warn!(%namespace, shard, %error, "SendSnapshot failed");
    }
}

async fn delete_shard<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = DeleteShardRequestView::decode_view(&message).map_err(decode_error)?;
    let response = director.delete_shard(&request).await?;
    respond(stream, response.encode_to_vec()).await
}

/// Makes `follower` a member of a split child if the headers of `stream` have
/// the split hash range, as Go's `setSplitHashRange`.
async fn set_split_hash_range<F: Fs + 'static>(
    follower: &FollowerController<F>,
    stream: &ShardEnd,
    term: i64,
) -> Result<(), Status> {
    let metadata = &stream.head().metadata;
    let Some(hash_range) = read_split_hash_range(metadata)? else {
        return Ok(());
    };
    let parent_hash_range = read_split_parent_hash_range(metadata)?;
    follower
        .set_split_hash_range(hash_range, parent_hash_range, term)
        .await;
    Ok(())
}

/// The only value of the header `name` of the call, as Go's `readHeader`.
fn header(stream: &ShardEnd, name: &str) -> Result<String, Status> {
    let mut values = stream.head().metadata.get_all(name).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        let message = if stream.head().metadata.contains_key(name) {
            format!("Request must include '{name}' metadata field only once")
        } else {
            format!("Request must include '{name}' metadata field")
        };
        return Err(Status::new(Code::Unknown, message));
    };
    Ok(String::from_utf8_lossy(value.as_bytes()).into_owned())
}

async fn add_follower<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = AddFollowerRequestView::decode_view(&message).map_err(decode_error)?;
    let follower = String::from_utf8_lossy(request.follower_name);
    tracing::info!(shard = request.shard, term = request.term, %follower, "Received AddFollower request");
    let leader = director.get_leader().inspect_err(|error| {
        tracing::warn!(shard = request.shard, %follower, %error, "AddFollower failed: could not get leader controller");
    })?;
    leader.add_follower(&request).await.inspect_err(|error| {
        tracing::warn!(shard = request.shard, term = request.term, %follower, %error, "AddFollower failed");
    })?;
    respond(stream, AddFollowerResponse::default().encode_to_vec()).await
}

async fn remove_observer<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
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
    let leader = director.get_leader().inspect_err(|error| {
        tracing::warn!(shard = request.shard, %follower, %error, "RemoveObserver failed: could not get leader controller");
    })?;
    let response = leader.remove_observer(&request).await.inspect_err(|error| {
        tracing::warn!(shard = request.shard, term = request.term, %follower, %error, "RemoveObserver failed");
    })?;
    respond(stream, response.encode_to_vec()).await
}

async fn freeze_shard<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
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
    let leader = director.get_leader().inspect_err(|error| {
        tracing::warn!(shard = request.shard, %error, "FreezeShard failed: could not get leader controller");
    })?;
    let response = leader.freeze(&request).await.inspect_err(|error| {
        tracing::warn!(shard = request.shard, term = request.term, %error, "FreezeShard failed");
    })?;
    respond(stream, response.encode_to_vec()).await
}

async fn get_status<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = GetStatusRequestView::decode_view(&message).map_err(decode_error)?;
    director.settle().await;
    match director.get_follower() {
        Ok(follower) => {
            return respond(stream, follower.get_status(&request)?.encode_to_vec()).await;
        }
        Err(DirectorError::ShardNotMember { .. }) => {}
        Err(error) => return Err(error.into()),
    }
    let leader = director.get_leader().map_err(|error| match error {
        ProtocolError::NodeIsNotLeader => ProtocolError::NodeIsNotMember,
        error => error,
    })?;
    respond(stream, leader.get_status().await?.encode_to_vec()).await
}

/// The output of `future`, or none if the client cancels the call first.
async fn until_cancelled<T>(stream: &ShardEnd, future: impl Future<Output = T>) -> Option<T> {
    let mut future = pin!(future);
    let mut cancelled = pin!(async { while !matches!(stream.next().await, ToShard::Cancel) {} });
    poll_fn(|cx| {
        if let Poll::Ready(output) = future.as_mut().poll(cx) {
            return Poll::Ready(Some(output));
        }
        cancelled.as_mut().poll(cx).map(|()| None)
    })
    .await
}

pub(crate) fn cancelled() -> Status {
    Status::new(Code::Canceled, "context canceled")
}

/// The request message of a unary call, or none if the client went away
/// before it sent it.
pub(crate) async fn request(stream: &ShardEnd) -> Option<Bytes> {
    stream.grant(1);
    match stream.next().await {
        ToShard::Message(message) => Some(message),
        ToShard::HalfClose | ToShard::Cancel => None,
    }
}

/// Sends the response message of a unary call.
pub(crate) async fn respond(stream: &ShardEnd, message: Vec<u8>) -> Result<(), Status> {
    stream
        .send(Bytes::from(message))
        .await
        .map_err(|_| cancelled())
}

pub(crate) fn decode_error(error: buffa::DecodeError) -> Status {
    Status::new(
        Code::Internal,
        format!("error decoding the request message: {error}"),
    )
}

pub(crate) fn ok() -> Status {
    Status::new(Code::Ok, "")
}

#[cfg(test)]
mod tests;
