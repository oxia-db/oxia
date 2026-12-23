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

//! CreateSession, KeepAlive and CloseSession.

use buffa::{Message, MessageView};
use bytes::Bytes;
use oxia_error::Status;
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequestView, CreateSessionRequestView, KeepAliveResponse, SessionHeartbeatView,
};
use roble::Fs;

use super::public::{complain, decode_error, resolve_leader};
use crate::controller::lead::leader_controller::LeaderError;
use crate::controller::lead::session_manager::SessionError;
use crate::controller::shard_director::ShardDirector;
use crate::rpc::rpc_provider::ReplicationRpc;

/// Serves `CreateSession`: starts a session of a client.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn create_session<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = CreateSessionRequestView::decode_view(message).map_err(decode_error)?;
    let leader = resolve_leader(director, Some(request.shard))?;
    let response = leader
        .create_session(&request)
        .await
        .map_err(|error| complain("Failed to create session", error))?;
    Ok(response.encode_to_bytes())
}

/// Serves `KeepAlive`: the heartbeat of a session.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn keep_alive<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = SessionHeartbeatView::decode_view(message).map_err(decode_error)?;
    let leader = resolve_leader(director, Some(request.shard))?;
    tracing::debug!(
        shard = request.shard,
        session = request.session_id,
        "Session keep alive"
    );
    leader
        .keep_alive(request.session_id)
        .await
        .map_err(|error| complain("Failed to listen to heartbeats", error))?;
    Ok(KeepAliveResponse::default().encode_to_bytes())
}

/// Serves `CloseSession`: ends a session, which deletes its ephemeral records.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn close_session<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = CloseSessionRequestView::decode_view(message).map_err(decode_error)?;
    let leader = resolve_leader(director, Some(request.shard))?;
    let response = leader
        .close_session(&request)
        .await
        .map_err(|error| match error {
            LeaderError::Session(SessionError::SessionNotFound) => Status::from(error),
            error => complain("Failed to close session", error),
        })?;
    Ok(response.encode_to_bytes())
}
