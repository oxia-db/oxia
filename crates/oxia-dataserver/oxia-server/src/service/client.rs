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

//! `OxiaClient`, the service of the clients, on the public port, from `public_rpc_server.go`.
//!
//! A handler decodes the request, runs it on the leader of its shard, and encodes the answer:
//! its error is the status that the call ends with. The shard goes on with what the client asked
//! for, even once it is gone (see [`stream`](super::stream)).

use std::rc::Rc;

use buffa::types::bytes_encoded_len;
use buffa::{Message, MessageView};
use bytes::Bytes;
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use grpc_compio::{Request, Response, Status};
use http::HeaderMap;
use oxia_error::{Code, LeaderHint, ProtocolError};
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequestView, CloseSessionResponse, CreateSessionRequestView, CreateSessionResponse,
    GetSequenceUpdatesRequestView, GetSequenceUpdatesResponse, KeepAliveResponse, ListRequestView,
    ListResponse, NotificationsRequestView, RangeScanRequestView, RangeScanResponse,
    ReadRequestView, ReadResponse, SessionHeartbeatView, ShardAssignmentsRequest, WriteRequest,
    WriteResponse,
};
use oxia_proto::services::v1::oxia_client_server::OxiaClient;
use oxia_rpc::headers::{METADATA_NAMESPACE, METADATA_SHARD_ID, read_header, read_header_int64};
use oxia_rt::Runtime;
use oxia_shard::error::ShardError;
use oxia_shard::rpc::{Replies, Requests};
use oxia_shard::{Promise, Role, Shard, ShardDirector, ShardReader, ShardWriter};
use tokio::sync::mpsc;

use super::stream::{Batches, ReplyStream, TaskReplies, stream_apart, stream_replies};
use crate::error::decode_error;
use crate::route::{CalledAuthority, refuse_authority};
use crate::slot::{DataSlot, ShardAssignmentsDispatcher};

/// The writes of a stream that wait for the shard, besides those that it has appended.
const WRITES_AHEAD: usize = 64;

/// The writes of a stream that wait for the client to take their responses.
const MAX_WRITE_STREAM_PENDING_WRITES: usize = 1024;

/// How many records, or how many bytes, fill a message of a read.
const MAX_TOTAL_SCAN_BATCH_COUNT: usize = 1000;
const MAX_TOTAL_LIST_KEY_SIZE: usize = 2 << (10 * 2);
const MAX_TOTAL_READ_VALUE_SIZE: usize = 2 << (10 * 2);

/// The service of the clients on a data slot.
#[derive(Debug)]
pub(crate) struct ClientService<D: ShardDirector + 'static> {
    /// Runs the handlers of the write streams.
    runtime: Runtime,
    handlers: Rc<Handlers<D>>,
}

impl<D: ShardDirector + 'static> ClientService<D> {
    /// The service of the calls that the slot of `slot_ctx` runs.
    #[must_use]
    pub(crate) fn new(slot_ctx: &SlotContext<DataSlot<D>>) -> Self {
        let slot = slot_ctx.local();
        ClientService {
            runtime: slot.runtime().clone(),
            handlers: Rc::new(Handlers {
                director: Rc::clone(slot.director()),
                assignments: Rc::clone(slot.assignments()),
            }),
        }
    }

    /// The replies of `handler` to `request`, which it makes as the client takes them, and
    /// no more once the client is gone.
    fn stream<H>(
        &self,
        request: Request<Bytes>,
        handler: H,
    ) -> Result<Response<ReplyStream>, Status>
    where
        H: AsyncFnOnce(&Handlers<D>, &[u8], &TaskReplies) -> Result<(), Status> + 'static,
    {
        refuse_authority(&request, request.get_ref())?;
        let (handlers, message) = (Rc::clone(&self.handlers), request.into_inner());
        Ok(Response::new(stream_replies(|replies| async move {
            handler(&handlers, &message, &replies).await
        })))
    }
}

impl<D: ShardDirector + 'static> OxiaClient for ClientService<D> {
    type GetShardAssignmentsStream = ReplyStream;

    async fn get_shard_assignments(
        &self,
        request: Request<Bytes>,
    ) -> Result<Response<ReplyStream>, Status> {
        let assignments = Rc::clone(&self.handlers.assignments);
        let authority = request.extensions().get::<CalledAuthority>().cloned();
        let authority = authority.and_then(|CalledAuthority(authority)| authority);
        let message = request.into_inner();
        Ok(Response::new(stream_replies(|replies| async move {
            get_shard_assignments(&assignments, authority.as_deref(), &message, &replies).await
        })))
    }

    async fn write(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        refuse_authority(&request, request.get_ref())?;
        let written = self.handlers.write(request.get_ref()).await;
        written.map(Response::new)
    }

    type WriteStreamStream = ReplyStream;

    async fn write_stream(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<ReplyStream>, Status> {
        let shard = write_stream_shard(request.metadata().as_ref())?;
        refuse_authority(&request, &[])?;
        let (handlers, writes) = (Rc::clone(&self.handlers), request.into_inner());
        Ok(Response::new(stream_apart(
            &self.runtime,
            writes,
            WRITES_AHEAD,
            |requests, replies| async move { handlers.write_stream(shard, requests, replies).await },
        )))
    }

    type ReadStream = ReplyStream;

    async fn read(&self, request: Request<Bytes>) -> Result<Response<ReplyStream>, Status> {
        self.stream(request, Handlers::read)
    }

    type ListStream = ReplyStream;

    async fn list(&self, request: Request<Bytes>) -> Result<Response<ReplyStream>, Status> {
        self.stream(request, Handlers::list)
    }

    type RangeScanStream = ReplyStream;

    async fn range_scan(&self, request: Request<Bytes>) -> Result<Response<ReplyStream>, Status> {
        self.stream(request, Handlers::range_scan)
    }

    type GetSequenceUpdatesStream = ReplyStream;

    async fn get_sequence_updates(
        &self,
        request: Request<Bytes>,
    ) -> Result<Response<ReplyStream>, Status> {
        self.stream(request, Handlers::get_sequence_updates)
    }

    type GetNotificationsStream = ReplyStream;

    async fn get_notifications(
        &self,
        request: Request<Bytes>,
    ) -> Result<Response<ReplyStream>, Status> {
        self.stream(request, Handlers::get_notifications)
    }

    async fn create_session(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let created = self.handlers.create_session(request.get_ref()).await;
        created.map(Response::new)
    }

    async fn keep_alive(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let kept = self.handlers.keep_alive(request.get_ref()).await;
        kept.map(Response::new)
    }

    async fn close_session(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let closed = self.handlers.close_session(request.get_ref()).await;
        closed.map(Response::new)
    }
}

/// The handlers of the calls, which outlive them.
#[derive(Debug)]
struct Handlers<D: ShardDirector + 'static> {
    director: Rc<D>,
    /// They name the leaders of the shards that the slot doesn't lead.
    assignments: Rc<ShardAssignmentsDispatcher>,
}

impl<D: ShardDirector + 'static> Handlers<D> {
    /// The shard `id`, which leads.
    fn leader(&self, id: i64) -> Result<Rc<D::Shard>, ShardError> {
        self.director.get(id, Some(Role::Leader))
    }

    async fn write(&self, message: &[u8]) -> Result<Bytes, Status> {
        let request = decode_write(message)?;
        let shard = require_shard(request.shard)?;
        let failed = |error| self.complain("Failed to perform write operation", shard, error);
        let leader = self.leader(shard).map_err(failed)?;
        let written = leader.write(request).await.map_err(failed)?;
        Ok(written.await.map_err(failed)?.encode_to_bytes())
    }

    /// The writes of a stream are answered in their order. A client that doesn't take the
    /// responses has to stop sending, as Go's write stream takes a slot for a response before
    /// it writes.
    async fn write_stream(
        &self,
        shard: i64,
        mut requests: Requests,
        replies: Replies,
    ) -> Result<(), Status> {
        let failed = "Failed to perform write operation";
        let refused = |error| self.complain(failed, shard, error);
        let leader = &self.leader(shard).map_err(refused)?;
        // The writes that the shard took, in their order
        let (slots, mut written) =
            mpsc::channel::<Promise<WriteResponse>>(MAX_WRITE_STREAM_PENDING_WRITES);
        let receiving = async move {
            loop {
                let slot = slots.reserve().await;
                let slot = slot.expect("the responses are sent while the requests are received");
                let Some(message) = requests.next().await? else {
                    break;
                };
                let request = decode_write(&message)?;
                slot.send(leader.write(request).await?);
            }
            // The stream ends with the last response
            drop(slots);
            Ok::<(), Status>(())
        };
        let sending = async {
            while let Some(response) = written.recv().await {
                replies.send(response.await?.encode_to_vec()).await?;
            }
            Ok::<(), Status>(())
        };
        let streaming = async {
            tokio::select! {
                biased;
                // The others may wait for a write that no follower takes
                () = replies.client_gone() => Err(ShardError::Cancelled.into()),
                Err(status) = receiving => Err(status),
                sent = sending => sent,
            }
        };
        // As Go's, a stream ends once the leader closes, with a status that the client
        // retries on the shard's next leader
        let ended = leader.while_leading(streaming).await.map_err(refused)?;
        let role = Role::Leader;
        let ended = ended.unwrap_or_else(|| Err(ShardError::NotLeader { role }.into()));
        ended.map_err(|error| complain(failed, error))
    }

    async fn read(&self, message: &[u8], replies: &TaskReplies) -> Result<(), Status> {
        let request = ReadRequestView::decode_view(message).map_err(decode_error)?;
        let shard = require_shard(request.shard)?;
        let read: Result<(), ShardError> = async {
            let leader = self.leader(shard)?;
            let _ends = leader.end_on_close(replies.call())?;
            let mut gets = leader.read(&request).await?;
            let rest = ReadResponse::default();
            let mut batches = Batches::new(replies, rest, MAX_TOTAL_READ_VALUE_SIZE);
            while let Some(response) = gets.next().await? {
                let value = response.value.as_deref().unwrap_or_default();
                batches.push(response, bytes_encoded_len(value)).await;
            }
            batches.finish().await;
            Ok(())
        }
        .await;
        read.map_err(|error| self.complain("Failed to perform read operation", shard, error))
    }

    async fn list(&self, message: &[u8], replies: &TaskReplies) -> Result<(), Status> {
        let request = ListRequestView::decode_view(message).map_err(decode_error)?;
        let shard = require_shard(request.shard)?;
        let listed: Result<(), ShardError> = async {
            let leader = self.leader(shard)?;
            let _ends = leader.end_on_close(replies.call())?;
            let mut keys = leader.list(&request).await?;
            // The responses say whether they include the end that the request asks for
            let rest = ListResponse {
                end_inclusive: keys.is_end_inclusive(),
                ..ListResponse::default()
            };
            let mut batches = Batches::new(replies, rest, MAX_TOTAL_LIST_KEY_SIZE);
            while let Some(key) = keys.next().await? {
                batches.push_bytes(key, bytes_encoded_len(key)).await;
            }
            batches.finish().await;
            Ok(())
        }
        .await;
        listed.map_err(|error| self.complain("Failed to perform list operation", shard, error))
    }

    async fn range_scan(&self, message: &[u8], replies: &TaskReplies) -> Result<(), Status> {
        let request = RangeScanRequestView::decode_view(message).map_err(decode_error)?;
        let shard = require_shard(request.shard)?;
        let scanned: Result<(), ShardError> = async {
            let leader = self.leader(shard)?;
            let _ends = leader.end_on_close(replies.call())?;
            let mut records = leader.range_scan(&request).await?;
            let rest = RangeScanResponse {
                end_inclusive: records.is_end_inclusive(),
                ..RangeScanResponse::default()
            };
            let batches = Batches::new(replies, rest, MAX_TOTAL_READ_VALUE_SIZE);
            let mut batches = batches.max_results(MAX_TOTAL_SCAN_BATCH_COUNT);
            while let Some(record) = records.next().await? {
                let bytes = record.value.as_ref().map_or(0, Vec::len);
                batches.push(record, bytes).await;
            }
            batches.finish().await;
            Ok(())
        }
        .await;
        scanned
            .map_err(|error| self.complain("Failed to perform range scan operation", shard, error))
    }

    /// Sends the last key of a sequence, each time that it changes. The updates end with the
    /// leader: the client asks the next one.
    async fn get_sequence_updates(
        &self,
        message: &[u8],
        replies: &TaskReplies,
    ) -> Result<(), Status> {
        let request = GetSequenceUpdatesRequestView::decode_view(message).map_err(decode_error)?;
        let shard = request.shard;
        tracing::debug!(shard, "Get sequence update request");
        let served: Result<(), ShardError> = async {
            let leader = self.leader(shard)?;
            let mut last_keys = leader.sequence_updates(request.key).await?;
            let updates = async {
                let mut response = GetSequenceUpdatesResponse::default();
                while let Some(key) = last_keys.next().await {
                    response.highest_sequence_key.clear();
                    response.highest_sequence_key.extend_from_slice(key);
                    replies.send(response.encode_to_vec()).await;
                }
            };
            leader.while_leading(updates).await.map(drop)
        }
        .await;
        served.map_err(|error| {
            self.complain("Failed to handle sequence updates request", shard, error)
        })
    }

    /// Sends the notifications after the offset of the request, until the leader ends.
    async fn get_notifications(&self, message: &[u8], replies: &TaskReplies) -> Result<(), Status> {
        let request = NotificationsRequestView::decode_view(message).map_err(decode_error)?;
        let shard = request.shard;
        tracing::debug!(shard, "Get notifications");
        let served: Result<(), ShardError> = async {
            let leader = self.leader(shard)?;
            let _ends = leader.end_on_close(replies.call())?;
            let after = request.start_offset_exclusive;
            let mut notifications = leader.notifications(after).await?;
            let notified = async {
                loop {
                    // The codec sends the encoded batches as they are
                    for (_, batch) in notifications.next().await?.iter() {
                        replies.send(batch.to_vec()).await;
                    }
                }
            };
            let ended = leader.while_leading(notified).await?;
            ended.unwrap_or(Err(ShardError::Closed))
        }
        .await;
        served
            .map_err(|error| self.complain("Failed to handle notifications request", shard, error))
    }

    async fn create_session(&self, message: &[u8]) -> Result<Bytes, Status> {
        let request = CreateSessionRequestView::decode_view(message).map_err(decode_error)?;
        let (shard, timeout_ms) = (request.shard, request.session_timeout_ms);
        let failed = |error| self.complain("Failed to create session", shard, error);
        let leader = self.leader(shard).map_err(failed)?;
        let created = leader.create_session(timeout_ms, request.client_identity);
        let response = CreateSessionResponse {
            session_id: created.await.map_err(failed)?,
            ..CreateSessionResponse::default()
        };
        Ok(response.encode_to_bytes())
    }

    async fn keep_alive(&self, message: &[u8]) -> Result<Bytes, Status> {
        let request = SessionHeartbeatView::decode_view(message).map_err(decode_error)?;
        let (shard, session) = (request.shard, request.session_id);
        tracing::debug!(shard, session, "Session keep alive");
        let kept = async { self.leader(shard)?.keep_alive(session).await }.await;
        kept.map_err(|error| self.complain("Failed to listen to heartbeats", shard, error))?;
        Ok(KeepAliveResponse::default().encode_to_bytes())
    }

    async fn close_session(&self, message: &[u8]) -> Result<Bytes, Status> {
        let request = CloseSessionRequestView::decode_view(message).map_err(decode_error)?;
        let (shard, session) = (request.shard, request.session_id);
        let closed = async { self.leader(shard)?.close_session(session).await }.await;
        closed.map_err(|error| match error {
            ShardError::SessionNotFound => Status::from(error),
            error => self.complain("Failed to close session", shard, error),
        })?;
        Ok(CloseSessionResponse::default().encode_to_bytes())
    }

    /// The status of `error`, of a call to `shard` that failed as `message` says, which is
    /// logged. The clients of a shard that another member leads get the leader that the
    /// assignments name: not those of one that has no leader yet, or whose writes are frozen
    /// for a split, as they wait for the next assignments.
    fn complain(&self, message: &str, shard: i64, error: ShardError) -> Status {
        if let ShardError::NotLeader { role } = &error
            && matches!(role, Role::NotMember | Role::Follower)
        {
            let leader = self.assignments.leader(shard).unwrap_or_default();
            let leader = &String::from_utf8_lossy(&leader);
            let error = ProtocolError::NodeIsNotLeader;
            return error.status(error.to_string(), Some(LeaderHint { shard, leader }));
        }
        complain(message, error)
    }
}

/// Sends the client that asks with `message`, on `authority`, the `assignments` of its
/// namespace, then each new version of them, until the server closes.
async fn get_shard_assignments(
    assignments: &ShardAssignmentsDispatcher,
    authority: Option<&str>,
    message: &[u8],
    replies: &TaskReplies,
) -> Result<(), Status> {
    let request = ShardAssignmentsRequest::decode_from_slice(message).map_err(decode_error)?;
    let namespace = &request.namespace;
    tracing::debug!(namespace = %namespace.escape_ascii(), "Shard assignments requests");
    let updates = assignments.register_for_updates(namespace, authority);
    let mut updates = updates.inspect_err(|error| {
        tracing::warn!(%error, "Failed to add client for shards assignments notifications");
    })?;
    while let Some(assignments) = updates.next().await {
        replies.send(assignments.encode_to_vec()).await;
    }
    Ok(())
}

/// The shard of a `WriteStream` whose call carries `headers`: its `shard-id` header. As Go,
/// which reads it for its logs, the call must also name its `namespace`.
fn write_stream_shard(headers: &HeaderMap) -> Result<i64, Status> {
    let shard = read_header_int64(headers, METADATA_SHARD_ID)?;
    read_header(headers, METADATA_NAMESPACE)?;
    Ok(shard)
}

/// The shard of a call that must name it.
fn require_shard(shard: Option<i64>) -> Result<i64, Status> {
    shard.ok_or_else(|| Status::invalid_argument("shard id is required"))
}

fn decode_write(mut message: &[u8]) -> Result<WriteRequest, Status> {
    let request = WriteRequest::decode(&mut message).map_err(decode_error)?;
    match request.validate_keys() {
        Ok(()) => Ok(request),
        Err(error) => Err(Status::invalid_argument(format!("oxia: {error}"))),
    }
}

/// The status of `error`, which is logged, as Go's `complain`: not at all for a call that its
/// client cancelled, and at debug level for the failures that redirect the client to another
/// node.
fn complain(message: &str, error: impl Into<Status>) -> Status {
    let status = error.into();
    match ProtocolError::from_status(&status) {
        _ if status.code() == Code::Cancelled => {}
        Some(ProtocolError::NodeIsNotLeader | ProtocolError::ResourceUnavailable) => {
            tracing::debug!(error = %status.message(), "{message}");
        }
        _ => tracing::warn!(error = %status.message(), "{message}"),
    }
    status
}

#[cfg(test)]
#[path = "../test/service/client/mod.rs"]
mod tests;
