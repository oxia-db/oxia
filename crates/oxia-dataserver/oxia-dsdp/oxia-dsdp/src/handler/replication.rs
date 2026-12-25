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
use oxia_proto::replication::{EntryId, TruncateRequestView, TruncateResponse};
use roble::Fs;

use crate::controller::shard_director::ShardDirector;
use crate::controller::term::SplitRange;
use crate::error::ShardError;
use crate::handler::public::decode_error;
use crate::rpc::rpc_provider::ReplicationRpc;

/// Serves `Truncate`: the shard, which it opens if no call did, truncates its log to the
/// head of the leader, as `message` asks.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn truncate<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = TruncateRequestView::decode_view(message).map_err(decode_error)?;
    let (shard, term) = (request.shard, request.term);
    let namespace = String::from_utf8_lossy(request.namespace);
    tracing::info!(%namespace, shard, term, "Received Truncate request");
    let handle = director.opened(shard)?;
    let truncated = handle.truncate(&namespace, term, request.head_entry_id.offset);
    let offset = truncated.await.inspect_err(|error| {
        tracing::warn!(shard, term, %error, "Truncate failed");
    })?;
    let head_entry_id = EntryId {
        term,
        offset,
        ..EntryId::default()
    };
    let response = TruncateResponse {
        head_entry_id: head_entry_id.into(),
        ..TruncateResponse::default()
    };
    Ok(response.encode_to_bytes())
}

/// The shard, the namespace and the term of a stream, from its headers, and the range of
/// the split child that it is for, if any.
struct Head {
    shard: i64,
    namespace: String,
    term: i64,
    split: Option<SplitRange>,
}

impl Head {
    fn read(headers: &HeaderMap) -> Result<Self, Status> {
        let shard = read_header_int64(headers, METADATA_SHARD_ID)?;
        let namespace = read_header(headers, METADATA_NAMESPACE)?;
        let term = read_term(headers)?;
        let split = match read_split_hash_range(headers)? {
            Some(hash_range) => Some(SplitRange {
                hash_range,
                parent_hash_range: read_split_parent_hash_range(headers)?,
            }),
            None => None,
        };
        Ok(Head {
            shard,
            namespace: String::from_utf8_lossy(namespace).into_owned(),
            term,
            split,
        })
    }
}

/// Serves `Replicate`: the shard appends the entries of `requests`, and
/// replies with its acknowledgements. The split headers of an observer make
/// the shard a member of a split child.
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
        split,
    } = Head::read(headers)?;
    tracing::info!(%namespace, shard, "Received Replicate request");
    let handle = director.opened(shard)?;
    let replicated = handle.append_entries(&namespace, term, split, requests, replies);
    replicated.await.map_err(|error| {
        if !matches!(error, ShardError::StreamEnded) {
            tracing::warn!(%namespace, shard, %error, "Replicate failed");
        }
        error.status()
    })
}

/// Serves `SendSnapshot`: the shard installs the snapshot whose chunks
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
        split,
    } = Head::read(headers)?;
    tracing::info!(%namespace, shard, term, "Received SendSnapshot request");
    let handle = director.opened(shard)?;
    let installed = handle.install_snapshot(&namespace, term, split, requests, replies);
    installed.await.map_err(|error| {
        tracing::warn!(%namespace, shard, term, %error, "SendSnapshot failed");
        error.status()
    })
}

#[cfg(test)]
#[path = "../test/handler/replication.rs"]
mod tests;
