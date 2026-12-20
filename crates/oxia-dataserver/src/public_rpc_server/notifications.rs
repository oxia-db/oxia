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

//! GetNotifications and GetSequenceUpdates, which stream until the client
//! cancels them.

use buffa::{Message, MessageView};
use oxia_common::rpc::grpc::Status;
use oxia_proto::io::oxia::proto::v1::{
    GetSequenceUpdatesRequestView, GetSequenceUpdatesResponse, NotificationsRequestView,
};
use roble::Fs;

use super::public_rpc_server::{complain, decode_error, request, respond, send, until_cancelled};
use crate::controller::lead::leader_controller::LeaderController;
use crate::router::stream::ShardEnd;
use crate::rpc::rpc_provider::ReplicationRpc;

pub(super) async fn get_notifications<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = NotificationsRequestView::decode_view(&message).map_err(decode_error)?;
    tracing::debug!(shard = request.shard, "Get notifications");
    // The codec sends the encoded batch as it is
    let notifications = leader.get_notifications(&request, async |_, batch: &[u8]| {
        send(stream, batch.to_vec()).await
    });
    until_cancelled(stream, notifications)
        .await?
        .map_err(|error| complain("Failed to handle notifications request", error))
}

pub(super) async fn get_sequence_updates<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = GetSequenceUpdatesRequestView::decode_view(&message).map_err(decode_error)?;
    tracing::debug!(shard = request.shard, "Get sequence update request");
    let mut waiter = leader.get_sequence_updates(&request).await?;
    let updates = async {
        let mut key = Vec::new();
        while waiter.receive(&mut key).await {
            let response = GetSequenceUpdatesResponse {
                highest_sequence_key: key.clone(),
                ..GetSequenceUpdatesResponse::default()
            };
            respond(stream, response.encode_to_vec()).await?;
        }
        Ok(())
    };
    until_cancelled(stream, updates).await?
}
