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
use oxia_common::constant::ProtocolError;
use oxia_common::rpc::grpc::{Code, Status};
use oxia_proto::replication::{
    AddFollowerRequestView, AddFollowerResponse, BecomeLeaderRequestView, BecomeLeaderResponse,
    GetStatusRequestView, NewTermRequestView,
};
use roble::Fs;

use crate::controller::shards_director::ShardDirector;
use crate::router::stream::{ShardEnd, ToShard};
use crate::rpc::rpc_provider::ReplicationRpc;

/// Serves `stream`, a call of the internal port to the shard of `director`.
pub(crate) async fn serve<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    stream: ShardEnd,
) {
    let status = match stream.head().method.name {
        "NewTerm" => new_term(director, &stream).await,
        "BecomeLeader" => become_leader(director, &stream).await,
        "AddFollower" => add_follower(director, &stream).await,
        "GetStatus" => get_status(director, &stream).await,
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

async fn get_status<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    GetStatusRequestView::decode_view(&message).map_err(decode_error)?;
    // The followers are not ported yet: the shard has a leader, or neither
    let leader = director.get_leader().map_err(|error| match error {
        ProtocolError::NodeIsNotLeader => ProtocolError::NodeIsNotMember,
        error => error,
    })?;
    respond(stream, leader.get_status().await.encode_to_vec()).await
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
