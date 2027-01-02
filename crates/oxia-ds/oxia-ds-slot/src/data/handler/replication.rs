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
//! internal port, from `internal_rpc_server.go`: their calls to a shard.

use std::rc::Rc;

use buffa::Message;
use bytes::Bytes;
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use grpc_compio::{Request, Response, Status};
use http::HeaderMap;
use oxia_async::Tasks;
use oxia_ds_shard::error::ShardError;
use oxia_ds_shard::{ShardDirector, ShardReplication, SplitRange};
use oxia_proto::replication::{EntryId, SnapshotResponse, TruncateRequest, TruncateResponse};
use oxia_proto::services::RequestView;
use oxia_proto::services::replication::oxia_log_replication_server::OxiaLogReplication;
use oxia_rpc::headers::{
    METADATA_NAMESPACE, METADATA_SHARD_ID, METADATA_TERM, read_header, read_header_int64,
    read_split_hash_range, read_split_parent_hash_range,
};
use oxia_stream::{REPLIES, ReplyStream, stream_apart};

use crate::DataSlot;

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
            director: Rc::clone(&slot.director),
            tasks: Rc::clone(&slot.tasks),
        }
    }
}

impl<D: ShardDirector + 'static> OxiaLogReplication for ReplicationService<D> {
    /// The shard, which the server opens if no call did, truncates its log to the head of the leader:
    /// even if the leader gives up on the call, as the service is shielded. It answers with the last entry
    /// left, for the leader to check that it has that one too, where Go's answers with the offset and the
    /// term of the leader.
    async fn truncate(
        &self,
        request: Request<RequestView<TruncateRequest>>,
    ) -> Result<Response<Bytes>, Status> {
        let request = request.get_ref().reborrow();
        let (shard, term) = (request.shard, request.term);
        let namespace = String::from_utf8_lossy(request.namespace);
        tracing::info!(%namespace, shard, term, "Received Truncate request");
        let truncated = async {
            let follower = self.director.get_or_create(shard, &namespace)?;
            let head = EntryId {
                term: request.head_entry_id.term,
                offset: request.head_entry_id.offset,
                ..EntryId::default()
            };
            follower.truncate(term, head).await
        };
        let head_entry_id = truncated.await.inspect_err(|error| {
            tracing::warn!(shard, term, %error, "Truncate failed");
        })?;
        let response = TruncateResponse {
            head_entry_id: head_entry_id.into(),
            ..TruncateResponse::default()
        };
        Ok(Response::new(response.encode_to_bytes()))
    }

    type ReplicateStream = ReplyStream;

    /// The shard appends the entries of the leader, and replies with its acknowledgements. The split
    /// headers of an observer make the shard a member of a split child.
    async fn replicate(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<ReplyStream>, Status> {
        let director = Rc::clone(&self.director);
        let headers = request.metadata().clone().into_headers();
        let entries = request.into_inner();
        let replicated = stream_apart(
            &self.tasks,
            entries,
            ENTRIES_AHEAD,
            REPLIES,
            |requests, replies| async move {
                let Head {
                    shard,
                    namespace,
                    term,
                    split,
                } = Head::read(&headers)?;
                tracing::info!(%namespace, shard, "Received Replicate request");
                let replicated = async {
                    let follower = director.get_or_create(shard, &namespace)?;
                    let started = follower.append_entries(term, split, requests, replies);
                    // None tells how it ends if what serves it panicked
                    started.await?.await.unwrap_or(Err(ShardError::StreamEnded))
                };
                replicated.await.map_err(|error| {
                    if !matches!(error, ShardError::StreamEnded) {
                        tracing::warn!(%namespace, shard, %error, "Replicate failed");
                    }
                    error.into()
                })
            },
        );
        Ok(Response::new(replicated))
    }

    /// The shard installs the snapshot of the leader, and replies once it has.
    async fn send_snapshot(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<Bytes>, Status> {
        let director = Rc::clone(&self.director);
        let headers = request.metadata().clone().into_headers();
        let chunks = request.into_inner();
        // One chunk at a time: they are large
        let installed = stream_apart(&self.tasks, chunks, 1, 1, |requests, replies| async move {
            let Head {
                shard,
                namespace,
                term,
                split,
            } = Head::read(&headers)?;
            tracing::info!(%namespace, shard, term, "Received SendSnapshot request");
            let installed = async {
                let follower = director.get_or_create(shard, &namespace)?;
                follower.install_snapshot(term, split, requests).await
            };
            let installed = installed.await.inspect_err(|error| {
                tracing::warn!(%namespace, shard, term, %error, "SendSnapshot failed");
            })?;
            // A stream without a chunk has no answer
            if let Some(ack_offset) = installed {
                let response = SnapshotResponse {
                    ack_offset,
                    ..SnapshotResponse::default()
                };
                // It fails once the leader is gone
                let _ = replies.send(response.encode_to_vec()).await;
            }
            Ok(())
        });
        installed.into_single().await.map(Response::new)
    }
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
        let term = read_header_int64(headers, METADATA_TERM)?;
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

#[cfg(test)]
#[path = "../../test/data/handler/replication.rs"]
mod tests;
