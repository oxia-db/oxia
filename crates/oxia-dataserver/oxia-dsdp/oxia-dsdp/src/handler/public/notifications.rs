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
use oxia_error::Status;
use oxia_proto::io::oxia::proto::v1::{
    GetSequenceUpdatesRequestView, GetSequenceUpdatesResponse, NotificationsRequestView,
};
use roble::Fs;

use super::public::{Called, decode_error};
use crate::controller::shard_director::ShardDirector;
use crate::rpc::rpc_provider::ReplicationRpc;
use oxia_dsapi::stream::ReplySink;

/// Serves `GetNotifications`: the changes of the shard from the offset that
/// `message` names.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn get_notifications<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
    replies: &impl ReplySink,
) -> Result<(), Status> {
    let request = NotificationsRequestView::decode_view(message).map_err(decode_error)?;
    let called = Called::find(director, Some(request.shard))?;
    tracing::debug!(shard = request.shard, "Get notifications");
    // The codec sends the encoded batch as it is
    called
        .shard
        .get_notifications(&request, async |_, batch: &[u8]| {
            Ok(replies.send(batch.to_vec()).await?)
        })
        .await
        .map_err(|error| called.complain("Failed to handle notifications request", error))
}

/// Serves `GetSequenceUpdates`: the last key of the sequence that `message`
/// names, each time that it changes.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn get_sequence_updates<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
    replies: &impl ReplySink,
) -> Result<(), Status> {
    let request = GetSequenceUpdatesRequestView::decode_view(message).map_err(decode_error)?;
    let called = Called::find(director, Some(request.shard))?;
    tracing::debug!(shard = request.shard, "Get sequence update request");
    let updates = called.shard.get_sequence_updates(&request).await;
    let mut updates = updates
        .map_err(|error| called.complain("Failed to handle sequence updates request", error))?;
    let mut key = Vec::new();
    while updates.receive(&mut key).await {
        let response = GetSequenceUpdatesResponse {
            highest_sequence_key: key.clone(),
            ..GetSequenceUpdatesResponse::default()
        };
        replies.send(response.encode_to_vec()).await?;
    }
    Ok(())
}
