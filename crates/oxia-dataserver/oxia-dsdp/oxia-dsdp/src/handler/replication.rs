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
use bytes::Bytes;
use http::HeaderMap;
use oxia_dsapi::headers::{
    METADATA_NAMESPACE, METADATA_SHARD_ID, read_header, read_header_int64, read_split_hash_range,
    read_split_parent_hash_range, read_term,
};
use oxia_dsapi::stream::{Replies, Requests};
use oxia_error::Status;
use oxia_proto::replication::TruncateRequestView;
use roble::Fs;

use crate::controller::follow::follower_controller::FollowerController;
use crate::controller::shard_director::ShardDirector;
use crate::error::FollowerError;
use crate::handler::public::decode_error;
use crate::rpc::rpc_provider::ReplicationRpc;

/// Serves `Truncate`: the follower of the shard, which it opens if it has
/// none, truncates its log to the head of the leader, as `message` asks.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn truncate<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = TruncateRequestView::decode_view(message).map_err(decode_error)?;
    let namespace = String::from_utf8_lossy(request.namespace);
    tracing::info!(%namespace, shard = request.shard, term = request.term, "Received Truncate request");
    let follower = director
        .opened(request.shard)?
        .get_or_create_follower(&namespace, request.term, None)
        .await
        .inspect_err(|error| {
            tracing::warn!(shard = request.shard, %error, "Truncate failed: could not get follower controller");
        })?;
    let response = follower.truncate(&request).await.inspect_err(|error| {
        tracing::warn!(shard = request.shard, term = request.term, %error, "Truncate failed");
    })?;
    Ok(response.encode_to_bytes())
}

/// The shard, the namespace and the term of a stream, from its headers.
struct Head {
    shard: i64,
    namespace: String,
    term: i64,
}

impl Head {
    fn read(headers: &HeaderMap) -> Result<Self, Status> {
        let shard = read_header_int64(headers, METADATA_SHARD_ID)?;
        let namespace = read_header(headers, METADATA_NAMESPACE)?;
        Ok(Head {
            shard,
            namespace: String::from_utf8_lossy(namespace).into_owned(),
            term: read_term(headers)?,
        })
    }
}

/// Serves `Replicate`: the follower appends the entries of `requests`, and
/// replies with its acknowledgements. The split headers of an observer make
/// the follower a member of a split child.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn replicate<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    headers: &HeaderMap,
    requests: Requests,
    replies: Replies,
) -> Result<(), Status> {
    let Head {
        shard,
        namespace,
        term,
    } = Head::read(headers)?;
    tracing::info!(%namespace, shard, "Received Replicate request");
    let follower = director
        .opened(shard)?
        .get_or_create_follower(&namespace, term, None)
        .await
        .inspect_err(|error| {
            tracing::warn!(%namespace, shard, %error, "Replicate failed: could not get follower controller");
        })?;
    set_split_hash_range(&follower, headers, term).await?;
    follower
        .append_entries(requests, replies, term)
        .await
        .map_err(|error| {
            if !matches!(error, FollowerError::Canceled) {
                tracing::warn!(%namespace, shard, %error, "Replicate failed");
            }
            error.status()
        })
}

/// Serves `SendSnapshot`: the follower installs the snapshot whose chunks
/// `requests` hold, and replies once it has.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn send_snapshot<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    headers: &HeaderMap,
    requests: Requests,
    replies: Replies,
) -> Result<(), Status> {
    let Head {
        shard,
        namespace,
        term,
    } = Head::read(headers)?;
    tracing::info!(%namespace, shard, term, "Received SendSnapshot request");
    let follower = director
        .opened(shard)?
        .get_or_create_follower(&namespace, term, None)
        .await
        .inspect_err(|error| {
            tracing::warn!(%namespace, shard, term, %error, "SendSnapshot failed: could not get follower controller");
        })?;
    set_split_hash_range(&follower, headers, term).await?;
    follower
        .install_snapshot(requests, replies)
        .await
        .map_err(|error| {
            tracing::warn!(%namespace, shard, %error, "SendSnapshot failed");
            error.status()
        })
}

async fn set_split_hash_range<F: Fs + 'static>(
    follower: &FollowerController<F>,
    headers: &HeaderMap,
    term: i64,
) -> Result<(), Status> {
    let Some(hash_range) = read_split_hash_range(headers)? else {
        return Ok(());
    };
    let parent_hash_range = read_split_parent_hash_range(headers)?;
    follower
        .set_split_hash_range(hash_range, parent_hash_range, term)
        .await;
    Ok(())
}

#[cfg(test)]
#[path = "../test/handler/replication.rs"]
mod tests;
