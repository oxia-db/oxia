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

//! The entry of the calls of the public port to a shard, and the helpers
//! that its calls share.

use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;

use bytes::Bytes;
use oxia_error::{Code, LeaderHint, ProtocolError, Status};
use roble::Fs;

use super::notifications::{get_notifications, get_sequence_updates};
use super::reads::{list, range_scan, read};
use super::sessions::{close_session, create_session, keep_alive};
use super::writes::{write, write_stream};
use crate::controller::lead::leader_controller::LeaderError;
use crate::controller::shard_director::{LeaderLookup, ShardController};
use crate::rpc::rpc_provider::ReplicationRpc;
use oxia_stream::stream::{ShardEnd, ToShard};

/// Serves `stream`, a call of the public port to the shard of `controller`.
pub async fn serve<F: Fs + 'static, R: ReplicationRpc + 'static>(
    controller: &ShardController<F, R>,
    stream: ShardEnd,
) {
    let status = match controller.leader() {
        Err(ProtocolError::NodeIsNotLeader) => Err(not_leader(
            controller.shard(),
            Some(controller.assignments()),
        )),
        Err(error) => Err(Status::from(error)),
        Ok(leader) => match stream.head().method.name {
            "Write" => write(&leader, &stream).await,
            "WriteStream" => write_stream(&leader, &stream).await,
            "Read" => read(&leader, &stream).await,
            "List" => list(&leader, &stream).await,
            "RangeScan" => range_scan(&leader, &stream).await,
            "GetNotifications" => get_notifications(&leader, &stream).await,
            "GetSequenceUpdates" => get_sequence_updates(&leader, &stream).await,
            "CreateSession" => create_session(&leader, &stream).await,
            "KeepAlive" => keep_alive(&leader, &stream).await,
            "CloseSession" => close_session(&leader, &stream).await,
            name => Err(Status::new(
                Code::Unimplemented,
                format!("method {name} not implemented"),
            )),
        },
    };
    stream.close(status.err().unwrap_or_else(ok));
}

/// The status of `error`, which is logged, as Go's `complain`: not at all
/// for a call that its client cancelled, and at debug level for the
/// failures that redirect the client to another node.
pub(super) fn complain(message: &str, error: impl Into<Status>) -> Status {
    let status = error.into();
    match ProtocolError::from_status(&status) {
        _ if status.code() == Code::Canceled => {}
        Some(ProtocolError::NodeIsNotLeader | ProtocolError::ResourceUnavailable) => {
            tracing::debug!(error = %status.message(), "{message}");
        }
        _ => tracing::warn!(error = %status.message(), "{message}"),
    }
    status
}

pub(super) async fn send(stream: &ShardEnd, message: Vec<u8>) -> Result<(), LeaderError> {
    stream
        .send(Bytes::from(message))
        .await
        .map_err(|_| LeaderError::Cancelled)
}

/// Runs `call` until the client of `stream` cancels it, after its request,
/// as Go's streams end with their context.
pub(super) async fn until_cancelled<T>(
    stream: &ShardEnd,
    call: impl Future<Output = T>,
) -> Result<T, Status> {
    let cancelled_by_client = async { while stream.next().await != ToShard::Cancel {} };
    let (mut call, mut cancelled_by_client) = (pin!(call), pin!(cancelled_by_client));
    poll_fn(|cx| {
        if let Poll::Ready(output) = call.as_mut().poll(cx) {
            return Poll::Ready(Ok(output));
        }
        cancelled_by_client
            .as_mut()
            .poll(cx)
            .map(|()| Err(cancelled()))
    })
    .await
}

pub(crate) fn cancelled() -> Status {
    Status::new(Code::Canceled, "context canceled")
}

/// The request message of a unary call, or none if the client went away
/// before it sent it.
pub async fn request(stream: &ShardEnd) -> Option<Bytes> {
    stream.grant(1);
    match stream.next().await {
        ToShard::Message(message) => Some(message),
        ToShard::HalfClose | ToShard::Cancel => None,
    }
}

/// Sends the response message of a unary call.
pub async fn respond(stream: &ShardEnd, message: Vec<u8>) -> Result<(), Status> {
    stream
        .send(Bytes::from(message))
        .await
        .map_err(|_| cancelled())
}

/// The status of a request message that doesn't decode, as grpc-go answers it.
#[must_use]
pub fn decode_error(error: buffa::DecodeError) -> Status {
    Status::new(
        Code::Internal,
        format!("error decoding the request message: {error}"),
    )
}

/// The status of a call that succeeded.
#[must_use]
pub fn ok() -> Status {
    Status::new(Code::Ok, "")
}

/// `ErrNodeIsNotLeader`, for `shard`, with the leader that the `assignments`
/// name, if any, as Go's `resolveLeader` gives it on the public port.
#[must_use]
pub fn not_leader<L: LeaderLookup + ?Sized>(shard: i64, assignments: Option<&L>) -> Status {
    let Some(assignments) = assignments else {
        return ProtocolError::NodeIsNotLeader.into();
    };
    let leader = assignments.leader(shard).unwrap_or_default();
    let leader = String::from_utf8_lossy(&leader);
    let hint = LeaderHint {
        shard,
        leader: &leader,
    };
    ProtocolError::NodeIsNotLeader.status(ProtocolError::NodeIsNotLeader.to_string(), Some(hint))
}

#[cfg(test)]
#[path = "../test/public_rpc_server/public_rpc_server.rs"]
mod tests;
