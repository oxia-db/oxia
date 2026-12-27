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

//! `OxiaLogReplication`, the service of the leaders of other servers, on the
//! internal port, and the handlers of their calls to a shard, from
//! `internal_rpc_server.go`.

use std::rc::Rc;

use buffa::Message;
use bytes::Bytes;
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use grpc_compio::{Request, Response, Status};
use http::HeaderMap;
use oxia_async::Tasks;
use oxia_proto::replication::{EntryId, TruncateRequest, TruncateResponse};
use oxia_proto::services::RequestView;
use oxia_proto::services::replication::oxia_log_replication_server::OxiaLogReplication;
use oxia_rpc::headers::{
    METADATA_NAMESPACE, METADATA_SHARD_ID, read_header, read_header_int64, read_split_hash_range,
    read_split_parent_hash_range, read_term,
};
use oxia_shard::error::ShardError;
use oxia_shard::replication::{Replies, Requests};
use oxia_shard::{ShardDirector, ShardReplication, SplitRange};

use crate::slot::DataSlot;
use crate::slot::stream::{ReplyStream, stream_apart};

/// The entries of a leader that wait for the log, besides the one that it
/// appends.
const ENTRIES_AHEAD: usize = 64;

/// The service of the leaders of other servers on a data slot.
#[derive(Debug)]
pub(crate) struct ReplicationService<D: ShardDirector + 'static> {
    director: Rc<D>,
    /// Those of the slot, which the streams run on.
    tasks: Rc<Tasks>,
}

impl<D: ShardDirector + 'static> ReplicationService<D> {
    /// The service of the calls that the slot of `slot_ctx` runs.
    #[must_use]
    pub(crate) fn new(slot_ctx: &SlotContext<DataSlot<D>>) -> Self {
        let slot = slot_ctx.local();
        ReplicationService {
            director: Rc::clone(slot.director()),
            tasks: Rc::clone(slot.tasks()),
        }
    }
}

impl<D: ShardDirector + 'static> OxiaLogReplication for ReplicationService<D> {
    async fn truncate(
        &self,
        request: Request<RequestView<TruncateRequest>>,
    ) -> Result<Response<Bytes>, Status> {
        // The shard truncates its log even if the leader gives up on the call
        let truncated = truncate(&*self.director, request.get_ref()).await;
        truncated.map(Response::new)
    }

    type ReplicateStream = ReplyStream;

    async fn replicate(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<ReplyStream>, Status> {
        let director = Rc::clone(&self.director);
        let headers = request.metadata().clone().into_headers();
        let entries = request.into_inner();
        Ok(Response::new(stream_apart(
            &self.tasks,
            entries,
            ENTRIES_AHEAD,
            |requests, replies| async move { replicate(&*director, &headers, requests, replies).await },
        )))
    }

    async fn send_snapshot(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<Bytes>, Status> {
        let director = Rc::clone(&self.director);
        let headers = request.metadata().clone().into_headers();
        let chunks = request.into_inner();
        // One chunk at a time: they are large
        let installed = stream_apart(&self.tasks, chunks, 1, |requests, replies| async move {
            send_snapshot(&*director, &headers, requests, replies).await
        });
        installed.into_single().await.map(Response::new)
    }
}

/// Serves `Truncate`: the shard, which it opens if no call did, truncates its log to the
/// head of the leader, as `request` asks.
async fn truncate(
    director: &impl ShardDirector,
    request: &RequestView<TruncateRequest>,
) -> Result<Bytes, Status> {
    let request = request.reborrow();
    let (shard, term) = (request.shard, request.term);
    let namespace = String::from_utf8_lossy(request.namespace);
    tracing::info!(%namespace, shard, term, "Received Truncate request");
    let truncated = async {
        let follower = director.get(shard, None)?;
        let head_offset = request.head_entry_id.offset;
        follower.truncate(&namespace, term, head_offset).await
    };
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
async fn replicate(
    director: &impl ShardDirector,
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
    let replicated = async {
        let follower = director.get(shard, None)?;
        let ended = follower.append_entries(&namespace, term, split, requests, replies);
        ended.await
    };
    replicated.await.map_err(|error| {
        if !matches!(error, ShardError::StreamEnded) {
            tracing::warn!(%namespace, shard, %error, "Replicate failed");
        }
        error.into()
    })
}

/// Serves `SendSnapshot`: the shard installs the snapshot whose chunks
/// `requests` hold, and replies once it has.
async fn send_snapshot(
    director: &impl ShardDirector,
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
    let installed = async {
        let follower = director.get(shard, None)?;
        let installed = follower.install_snapshot(&namespace, term, split, requests, replies);
        installed.await
    };
    installed.await.map_err(|error| {
        tracing::warn!(%namespace, shard, term, %error, "SendSnapshot failed");
        error.into()
    })
}

#[cfg(test)]
#[path = "../../../test/slot/data/service/replication.rs"]
mod tests;
