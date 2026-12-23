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

//! The handlers of the calls of the leaders of other servers to a shard,
//! from `internal_rpc_server.go`.

use buffa::{Message, MessageView};
use oxia_error::{Code, Status};
use oxia_proto::replication::TruncateRequestView;
use oxia_rpc::grpc::METADATA_NAMESPACE;
use oxia_stream::metadata::{read_split_hash_range, read_split_parent_hash_range};
use oxia_stream::stream::ShardEnd;
use roble::Fs;

use crate::controller::follow::follower_controller::{FollowerController, FollowerError};
use crate::controller::shard_director::ShardController;
use crate::public_rpc_server::{decode_error, request, respond};
use crate::rpc::rpc_provider::ReplicationRpc;

/// Serves `Truncate`: the follower of the shard, which it opens if it has
/// none, truncates its log to the head of the leader.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn truncate<F: Fs + 'static, R: ReplicationRpc + 'static>(
    controller: &ShardController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = TruncateRequestView::decode_view(&message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    tracing::info!(%namespace, shard = request.shard, term = request.term, "Received Truncate request");
    let follower = controller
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
pub async fn replicate<F: Fs + 'static, R: ReplicationRpc + 'static>(
    controller: &ShardController<F, R>,
    stream: ShardEnd,
) {
    let shard = controller.shard();
    let term = stream.head().term.unwrap_or(-1);
    let namespace = match header(&stream, METADATA_NAMESPACE) {
        Ok(namespace) => namespace,
        Err(status) => return stream.close(status),
    };
    tracing::info!(%namespace, shard, "Received Replicate request");
    let follower = match controller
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
pub async fn send_snapshot<F: Fs + 'static, R: ReplicationRpc + 'static>(
    controller: &ShardController<F, R>,
    stream: ShardEnd,
) {
    let shard = controller.shard();
    let term = stream.head().term.unwrap_or(-1);
    let namespace = match header(&stream, METADATA_NAMESPACE) {
        Ok(namespace) => namespace,
        Err(status) => return stream.close(status),
    };
    tracing::info!(%namespace, shard, term, "Received SendSnapshot request");
    let follower = match controller
        .get_or_create_follower(&namespace, term, None)
        .await
    {
        Ok(follower) => follower,
        Err(error) => {
            tracing::warn!(%namespace, shard, term, %error, "SendSnapshot failed: could not get follower controller");
            return stream.close(error.into());
        }
    };
    if let Err(status) = set_split_hash_range(&follower, &stream, term).await {
        return stream.close(status);
    }
    if let Err(error) = follower.install_snapshot(stream).await {
        tracing::warn!(%namespace, shard, %error, "SendSnapshot failed");
    }
}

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

#[cfg(test)]
#[path = "../test/replication_rpc_server/replication_rpc_server.rs"]
mod tests;
