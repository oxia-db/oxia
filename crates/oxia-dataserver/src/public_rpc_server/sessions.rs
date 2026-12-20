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
use oxia_common::rpc::grpc::Status;
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequestView, CreateSessionRequestView, KeepAliveResponse, SessionHeartbeatView,
};
use roble::Fs;

use super::public_rpc_server::{complain, decode_error, request, respond};
use crate::controller::lead::leader_controller::{LeaderController, LeaderError};
use crate::controller::lead::session_manager::SessionError;
use crate::router::stream::ShardEnd;
use crate::rpc::rpc_provider::ReplicationRpc;

pub(super) async fn create_session<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = CreateSessionRequestView::decode_view(&message).map_err(decode_error)?;
    let response = leader
        .create_session(&request)
        .await
        .map_err(|error| complain("Failed to create session", error))?;
    respond(stream, response.encode_to_vec()).await
}

pub(super) async fn keep_alive<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = SessionHeartbeatView::decode_view(&message).map_err(decode_error)?;
    tracing::debug!(
        shard = request.shard,
        session = request.session_id,
        "Session keep alive"
    );
    leader
        .keep_alive(request.session_id)
        .await
        .map_err(|error| complain("Failed to listen to heartbeats", error))?;
    respond(stream, KeepAliveResponse::default().encode_to_vec()).await
}

pub(super) async fn close_session<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = CloseSessionRequestView::decode_view(&message).map_err(decode_error)?;
    let response = leader
        .close_session(&request)
        .await
        .map_err(|error| match error {
            LeaderError::Session(SessionError::SessionNotFound) => Status::from(error),
            error => complain("Failed to close session", error),
        })?;
    respond(stream, response.encode_to_vec()).await
}
