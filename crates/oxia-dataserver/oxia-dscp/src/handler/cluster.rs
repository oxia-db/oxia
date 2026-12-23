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

//! The calls that are for the whole server: those of the coordinator, and
//! `GetShardAssignments` ([routing](../../../../../docs/rust/3-routing.md) §9).
//!
//! The data slot that accepts one serves it. `Handshake` and
//! `PushShardAssignments` change the whole server: the slot mails the change to
//! the ctl slot, which does one at a time, as Go does under the locks of its
//! manifest and of its dispatcher.
//!
//! What they log names the client (`peer`), as in Go. At info the logger leaves
//! out the spans of the calls, which name it too.
//!
//! Nothing uses them yet: the data server serves these calls with
//! [`no_shard`](crate::no_shard).

use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::pin;
use std::task::Poll;

use buffa::{EnumValue, Message};
use bytes::Bytes;
use grpc_compio::codec::Streaming;
use grpc_compio::routing::SlotId;
use grpc_compio::server::SlotContext;
use oxia_dsapi::assignment::{Assignments, ShardAssignmentsDispatcher};
use oxia_dsapi::stream::Replies;
use oxia_dsdp::feature;
use oxia_dsdp::handler::public::decode_error;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_error::{Code, ProtocolError, Status};
use oxia_proto::io::oxia::proto::v1::{ShardAssignments, ShardAssignmentsRequest};
use oxia_proto::replication::{
    CoordinationShardAssignmentsResponse, Feature, GetInfoRequest, GetInfoResponse,
    HandshakeRequest, HandshakeResponse, HandshakeStatus,
};
use roble::Fs;
use tokio::sync::oneshot;
use tracing::field::display;

use crate::manifest::ManifestError;
use crate::slots::{CtlMessage, Data};

#[cfg(test)]
#[path = "../test/handler/cluster/mod.rs"]
mod tests;

/// Asks the ctl slot for a change of the server.
async fn ask_ctl<F: Fs + 'static, R: ReplicationRpc + 'static, T>(
    slot_ctx: &SlotContext<Data<F, R>>,
    change: impl FnOnce(oneshot::Sender<Result<T, ProtocolError>>) -> CtlMessage,
) -> Result<T, ProtocolError> {
    let (reply, answer) = oneshot::channel();
    let ctl = slot_ctx.bridge().mailbox(SlotId::new(0));
    // Fails, as the answer then does, if the ctl slot has stopped
    let _ = ctl.mail(change(reply)).await;
    answer
        .await
        .unwrap_or(Err(ProtocolError::ResourceUnavailable))
}

/// Serves `Handshake`: binds the server to the instance that `message` names,
/// and answers with the features of the binary.
///
/// An id that isn't UTF-8 is refused. Go binds the server to it, but writes it
/// in the `MANIFEST` with U+FFFD in place of the bad bytes, and so belongs to
/// another instance once it restarts.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn handshake<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot_ctx: &SlotContext<Data<F, R>>,
    message: &[u8],
    peer: Option<SocketAddr>,
) -> Result<Bytes, Status> {
    let request = HandshakeRequest::decode_from_slice(message).map_err(decode_error)?;
    let peer = peer.map(display);
    tracing::info!(
        peer,
        instance_id = %request.instance_id.escape_ascii(),
        "Received Handshake request"
    );
    let instance_id = String::from_utf8(request.instance_id)
        .map_err(|_| Status::invalid_argument("instance id must be UTF-8"))?;
    let bound = ask_ctl(slot_ctx, |reply| CtlMessage::Bind { instance_id, reply });
    let status = match bound.await? {
        Ok(true) => HandshakeStatus::HANDSHAKE_STATUS_BOUND,
        Ok(false) => HandshakeStatus::HANDSHAKE_STATUS_ALREADY_BOUND,
        Err(ManifestError::OtherInstanceId { .. }) => HandshakeStatus::HANDSHAKE_STATUS_MISMATCH,
        Err(error @ ManifestError::EmptyInstanceId) => {
            return Err(Status::invalid_argument(error.to_string()));
        }
        Err(error) => {
            tracing::warn!(peer, %error, "Failed to bind instance id");
            // As grpc-go answers an error that is no status
            return Err(Status::new(Code::Unknown, error.to_string()));
        }
    };
    let response = HandshakeResponse {
        status: status.into(),
        features_supported: list_features(),
        ..Default::default()
    };
    Ok(response.encode_to_bytes())
}

/// Serves `GetInfo`, which `Handshake` has replaced: answers with the features
/// of the binary.
///
/// # Errors
///
/// The status that the call ends with.
pub fn get_info(message: &[u8], peer: Option<SocketAddr>) -> Result<Bytes, Status> {
    GetInfoRequest::decode_from_slice(message).map_err(decode_error)?;
    tracing::info!(peer = peer.map(display), "Received GetInfo request");
    let response = GetInfoResponse {
        features_supported: list_features(),
        ..Default::default()
    };
    Ok(response.encode_to_bytes())
}

/// The features that the server announces to the coordinator: those that the
/// binary supports.
fn list_features() -> Vec<EnumValue<Feature>> {
    feature::SUPPORTED.map(EnumValue::from).into()
}

/// Serves `PushShardAssignments`: gives every data slot the assignments that
/// `requests` hold, each version once the one before it is applied, until the
/// coordinator ends its request, or the server closes.
///
/// The coordinator keeps the stream open, and opens another whenever it ends.
/// So the close ends it at once, whatever it waits for.
///
/// The answer is an empty message, as the generated service sends one with
/// `OK`. Go sends none, and its coordinator reads the stream only for its end.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn push_shard_assignments<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot_ctx: &SlotContext<Data<F, R>>,
    mut requests: Streaming<Bytes>,
    peer: Option<SocketAddr>,
) -> Result<Bytes, Status> {
    let peer = peer.map(display);
    tracing::info!(peer, "Received shard assignment request from coordinator");
    let mut closed = pin!(slot_ctx.local().assignments().closed());
    let mut pushed = pin!(async {
        while let Some(message) = requests.message().await? {
            let message = ShardAssignments::decode_from_slice(&message).map_err(decode_error)?;
            let assignments = Box::new(Assignments::from(message));
            ask_ctl(slot_ctx, |reply| CtlMessage::Assign { assignments, reply }).await?;
        }
        Ok(())
    });
    poll_fn(|cx| match closed.as_mut().poll(cx) {
        Poll::Ready(()) => Poll::Ready(Ok(())),
        Poll::Pending => pushed.as_mut().poll(cx),
    })
    .await
    .inspect_err(|error: &Status| {
        tracing::warn!(peer, %error, "Failed to provide shards assignments updates");
    })?;
    Ok(CoordinationShardAssignmentsResponse::default().encode_to_bytes())
}

/// Serves `GetShardAssignments`: sends the client `peer`, which asks with
/// `message` on `authority`, the `assignments` of its namespace, then each new
/// version of them, until the server closes.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn get_shard_assignments(
    assignments: &ShardAssignmentsDispatcher,
    authority: Option<&str>,
    peer: Option<SocketAddr>,
    message: &[u8],
    replies: &Replies,
) -> Result<(), Status> {
    let request = ShardAssignmentsRequest::decode_from_slice(message).map_err(decode_error)?;
    let peer = peer.map(display);
    tracing::debug!(
        peer,
        namespace = %request.namespace.escape_ascii(),
        "Shard assignments requests"
    );
    let updates = assignments.register_for_updates(&request.namespace, authority);
    let mut updates = updates.inspect_err(|error| {
        tracing::warn!(
            peer,
            %error,
            "Failed to add client for shards assignments notifications"
        );
    })?;
    while let Some(assignments) = updates.next().await {
        replies.send(assignments.encode_to_vec()).await?;
    }
    Ok(())
}
