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

//! The calls for no shard
//! ([routing](../../../../../docs/rust/3-routing.md) §9), which the core that
//! accepts them serves: `GetShardAssignments` from its copy of the
//! assignments, and `GetInfo` from the features of the binary. Those of the
//! health service are in [`health`].
//!
//! `PushShardAssignments` and `Handshake` change the whole server. The core
//! passes what they ask to the control thread ([`serve_coordinator`]), which
//! does one thing at a time and tells every core, as Go does under the locks
//! of its dispatcher and of its manifest.

use std::future::poll_fn;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

use buffa::{EnumValue, Message};
use bytes::Bytes;
use oxia_common::constant::ProtocolError;
use oxia_common::feature;
use oxia_common::rpc::grpc::{Code, Status};
use oxia_common::rpc::grpc_server::{Call, Requests};
use oxia_proto::io::oxia::proto::v1::{ShardAssignments, ShardAssignmentsRequest};
use oxia_proto::replication::{
    Feature, GetInfoRequest, GetInfoResponse, HandshakeRequest, HandshakeResponse, HandshakeStatus,
};
use roble::Fs;
use tokio::sync::oneshot;

use super::health;
use super::inbox::{Inbox, Sender, ToCore};
use super::method::{Method, decode_status};
use crate::assignment::{Assignments, ShardAssignmentsDispatcher};
use crate::manifest::{Manifest, ManifestError};

#[cfg(test)]
pub(crate) mod tests;

/// What the coordinator asks of the whole server, which the core that accepts
/// the call passes to the control thread.
///
/// The answer goes straight to the call, whose task the control thread wakes:
/// a server gets few of them.
#[derive(Debug)]
pub enum CoordinatorRequest {
    /// New assignments, from `PushShardAssignments`.
    Assign {
        /// The message of the call, which the control thread decodes: that of
        /// a large cluster would hold back the other calls of the core.
        message: Bytes,
        /// Gets `Internal` if the message doesn't decode.
        answer: oneshot::Sender<Result<(), Status>>,
    },
    /// The instance that the server belongs to, from `Handshake`.
    Bind {
        /// The id of the instance.
        instance_id: String,
        /// Gets what [`Manifest::set_instance_id`] returns.
        answer: oneshot::Sender<Result<bool, ManifestError>>,
    },
}

/// Serves the `requests` of the coordinator, on the control thread, which owns
/// the `manifest`, until no core can send one. It tells the `cores` of the
/// server, all of them, what changes.
///
/// It takes one request at a time. So the cores get the assignments in one
/// order, and end up with the same, when two coordinators push them at once,
/// each to a core of its own.
pub async fn serve_coordinator<F: Fs>(
    mut requests: Inbox<CoordinatorRequest>,
    mut manifest: Manifest<F>,
    cores: Vec<Sender<ToCore>>,
) {
    // A call that has ended meanwhile doesn't wait for its answer
    while let Some(request) = requests.next().await {
        match request {
            CoordinatorRequest::Assign { message, answer } => {
                let _ = answer.send(assign(&message, &cores));
            }
            CoordinatorRequest::Bind {
                instance_id,
                answer,
            } => {
                let _ = answer.send(bind(&mut manifest, &instance_id, &cores).await);
            }
        }
    }
}

/// Gives the `cores` the assignments of `message`, as Go's
/// `updateShardAssignment`.
fn assign(message: &[u8], cores: &[Sender<ToCore>]) -> Result<(), Status> {
    let message = ShardAssignments::decode_from_slice(message).map_err(decode_status)?;
    let assignments = Arc::new(Assignments::from(message));
    if tracing::enabled!(tracing::Level::DEBUG) {
        tracing::debug!(?assignments, "Update shard assignments.");
    } else {
        tracing::info!("Update shard assignments.");
    }
    for core in cores {
        core.send(ToCore::Assignments(Arc::clone(&assignments)));
    }
    Ok(())
}

/// Binds the server to the instance `instance_id`, and returns whether this
/// request bound it, once every one of the `cores` knows: the calls that
/// follow carry the id, those of the coordinator and those of the leaders on
/// other servers, and any core may get them.
async fn bind<F: Fs>(
    manifest: &mut Manifest<F>,
    instance_id: &str,
    cores: &[Sender<ToCore>],
) -> Result<bool, ManifestError> {
    let bound = manifest.set_instance_id(instance_id).await?;
    if bound {
        for core in cores {
            let (done, told) = oneshot::channel();
            core.send(ToCore::Bound {
                instance_id: instance_id.to_owned(),
                done,
            });
            // Fails for a core that has stopped, which gets no more calls
            let _ = told.await;
        }
    }
    Ok(bound)
}

/// Serves a call for no shard to `method`, of the public port, whose request
/// is `message`.
pub(super) async fn serve_public(
    method: &Method,
    message: &[u8],
    assignments: &ShardAssignmentsDispatcher,
    call: Call<'_>,
) -> Result<(), Status> {
    if method.service == health::SERVICE {
        return health::serve(method, message, assignments, call).await;
    }
    // `GetShardAssignments`, the only other one
    get_shard_assignments(message, assignments, call).await
}

/// Serves `GetShardAssignments`: sends the client that asks with `message` the
/// `assignments` of its namespace, then each new version of them, until the
/// server closes. The call is dropped when the client goes away.
async fn get_shard_assignments(
    message: &[u8],
    assignments: &ShardAssignmentsDispatcher,
    mut call: Call<'_>,
) -> Result<(), Status> {
    let request = ShardAssignmentsRequest::decode_from_slice(message).map_err(decode_status)?;
    tracing::debug!(
        namespace = %request.namespace.escape_ascii(),
        "Shard assignments requests"
    );
    let updates = assignments.register_for_updates(&request.namespace, call.authority());
    let mut updates = updates.inspect_err(|error| {
        tracing::warn!(
            %error,
            "Failed to add client for shards assignments notifications"
        );
    })?;
    while let Some(assignments) = updates.next().await {
        let message = assignments.encode_to_vec();
        call.responses.send(message.into()).await?;
    }
    Ok(())
}

/// Serves a call for no shard to `method`, of the internal port, whose request
/// is `message` unless it is a stream: `coordinator` is the inbox of
/// [`serve_coordinator`].
pub(super) async fn serve_internal(
    method: &Method,
    message: &[u8],
    assignments: &ShardAssignmentsDispatcher,
    coordinator: &Sender<CoordinatorRequest>,
    mut call: Call<'_>,
) -> Result<(), Status> {
    if method.service == health::SERVICE {
        return health::serve(method, message, assignments, call).await;
    }
    let response = match method.name {
        "PushShardAssignments" => {
            return push_shard_assignments(assignments, coordinator, &mut call.requests).await;
        }
        "Handshake" => handshake(message, coordinator).await?.encode_to_vec(),
        // `GetInfo`, the last one
        _ => get_info(message)?.encode_to_vec(),
    };
    call.responses.send(response.into()).await
}

/// Serves `PushShardAssignments`: has the control thread apply the assignments
/// that come, each message once the one before it is applied, until the
/// coordinator ends its request, or the server closes. As in Go, no message
/// answers it.
///
/// The coordinator keeps the stream open, and opens another whenever it ends.
/// So the close ends it at once, whatever it waits for.
async fn push_shard_assignments(
    assignments: &ShardAssignmentsDispatcher,
    coordinator: &Sender<CoordinatorRequest>,
    requests: &mut Requests<'_>,
) -> Result<(), Status> {
    tracing::info!("Received shard assignment request from coordinator");
    let mut closed = pin!(assignments.closed());
    let mut pushed = pin!(async {
        while let Some(message) = requests.next().await? {
            ask(coordinator, |answer| CoordinatorRequest::Assign {
                message,
                answer,
            })
            .await??;
        }
        Ok(())
    });
    poll_fn(|cx| match closed.as_mut().poll(cx) {
        Poll::Ready(()) => Poll::Ready(Ok(())),
        Poll::Pending => pushed.as_mut().poll(cx),
    })
    .await
    .inspect_err(|error| {
        tracing::warn!(%error, "Failed to provide shards assignments updates");
    })
}

/// Serves `Handshake`: binds the server to the instance that `message` names,
/// and answers with the features of the binary.
///
/// An id that isn't UTF-8 is refused. Go binds the server to it, but writes it
/// in the `MANIFEST` with U+FFFD in place of the bad bytes, and so belongs to
/// another instance once it restarts.
async fn handshake(
    message: &[u8],
    coordinator: &Sender<CoordinatorRequest>,
) -> Result<HandshakeResponse, Status> {
    let request = HandshakeRequest::decode_from_slice(message).map_err(decode_status)?;
    tracing::info!(
        instance_id = %request.instance_id.escape_ascii(),
        "Received Handshake request"
    );
    let instance_id = String::from_utf8(request.instance_id)
        .map_err(|_| Status::new(Code::InvalidArgument, "instance id must be UTF-8"))?;
    let bound = ask(coordinator, |answer| CoordinatorRequest::Bind {
        instance_id,
        answer,
    });
    let status = match bound.await? {
        Ok(true) => HandshakeStatus::HANDSHAKE_STATUS_BOUND,
        Ok(false) => HandshakeStatus::HANDSHAKE_STATUS_ALREADY_BOUND,
        Err(ManifestError::OtherInstanceId { .. }) => HandshakeStatus::HANDSHAKE_STATUS_MISMATCH,
        Err(error @ ManifestError::EmptyInstanceId) => {
            return Err(Status::new(Code::InvalidArgument, error.to_string()));
        }
        Err(error) => {
            tracing::warn!(%error, "Failed to bind instance id");
            // As grpc-go answers an error that is no status
            return Err(Status::new(Code::Unknown, error.to_string()));
        }
    };
    Ok(HandshakeResponse {
        status: status.into(),
        features_supported: features(),
        ..Default::default()
    })
}

/// Serves `GetInfo`, which `Handshake` has replaced, and whose request is
/// `message`: answers with the features of the binary.
fn get_info(message: &[u8]) -> Result<GetInfoResponse, Status> {
    GetInfoRequest::decode_from_slice(message).map_err(decode_status)?;
    tracing::info!("Received GetInfo request");
    Ok(GetInfoResponse {
        features_supported: features(),
        ..Default::default()
    })
}

/// The features that the server announces to the coordinator: those that the
/// binary supports.
fn features() -> Vec<EnumValue<Feature>> {
    feature::SUPPORTED.map(EnumValue::from).into()
}

/// Sends the `coordinator`'s inbox the request that has the given answer, and
/// waits for the answer: `ErrResourceUnavailable` without a control thread,
/// which stops with the server.
async fn ask<T>(
    coordinator: &Sender<CoordinatorRequest>,
    request: impl FnOnce(oneshot::Sender<T>) -> CoordinatorRequest,
) -> Result<T, ProtocolError> {
    let (answer, answered) = oneshot::channel();
    coordinator.send(request(answer));
    answered
        .await
        .map_err(|_| ProtocolError::ResourceUnavailable)
}
