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
//! Each call runs a request on the leader of its shard, and encodes the answer: its error is the
//! status that the call ends with. The shard goes on with what the client asked for, even once it is
//! gone (see [`oxia_stream`]).

use std::rc::Rc;

use buffa::Message;
use buffa::types::bytes_encoded_len;
use buffa::view::OwnedView;
use bytes::Bytes;
use futures_util::{TryStreamExt, stream};
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use grpc_compio::{Request, Response, Status};
use oxia_async::Tasks;
use oxia_ds_shard::error::ShardError;
use oxia_ds_shard::{
    MAX_WRITE_STREAM_PENDING_WRITES, Role, ShardDirector, ShardReader, ShardSession, ShardWriter,
};
use oxia_error::{Code, LeaderHint, ProtocolError};
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequest, CloseSessionResponse, CreateSessionRequest, CreateSessionResponse,
    GetSequenceUpdatesRequest, GetSequenceUpdatesResponse, KeepAliveResponse, ListRequest,
    ListResponse, NotificationsRequest, RangeScanRequest, RangeScanResponse, ReadRequest,
    ReadResponse, SessionHeartbeat, ShardAssignmentsRequest, WriteRequest,
};
use oxia_proto::services::RequestView;
use oxia_proto::services::v1::oxia_client_server::OxiaClient;
use oxia_rpc::headers::{METADATA_NAMESPACE, METADATA_SHARD_ID, read_header, read_header_int64};
use oxia_stream::{Batches, ClientGone, ReplyStream, TaskReplies, stream_apart, stream_replies};

use crate::DataSlot;
use crate::assignments::SlotAssignments;
use crate::initial::leader_of_initial_shards;

/// How many records, or how many bytes, fill a message of a read.
const MAX_TOTAL_SCAN_BATCH_COUNT: usize = 1000;
const MAX_TOTAL_LIST_KEY_SIZE: usize = 2 << (10 * 2);
const MAX_TOTAL_READ_VALUE_SIZE: usize = 2 << (10 * 2);

/// The writes of a stream that wait for the shard, besides those that it has appended.
const WRITES_AHEAD: usize = 64;

/// The service of the clients on a data slot. A clone is the same service, for a call that outlives
/// its method.
#[derive(Debug)]
pub(crate) struct ClientService<D: ShardDirector + 'static> {
    director: Rc<D>,
    /// They name the leaders of the shards that the slot doesn't lead.
    assignments: Rc<SlotAssignments>,
    /// Those of the slot, which the streams run on.
    tasks: Rc<Tasks>,
}

impl<D: ShardDirector + 'static> Clone for ClientService<D> {
    fn clone(&self) -> Self {
        ClientService {
            director: Rc::clone(&self.director),
            assignments: Rc::clone(&self.assignments),
            tasks: Rc::clone(&self.tasks),
        }
    }
}

impl<D: ShardDirector + 'static> ClientService<D> {
    /// The service of the calls that the slot of `slot_ctx` runs.
    #[must_use]
    pub(crate) fn new(slot_ctx: &SlotContext<DataSlot<D>>) -> Self {
        let slot = slot_ctx.local();
        ClientService {
            director: Rc::clone(&slot.director),
            assignments: Rc::clone(&slot.assignments),
            tasks: Rc::clone(&slot.tasks),
        }
    }

    /// The replies of `handler` to `request`, which it makes as the client takes them, and
    /// no more once the client is gone.
    fn stream<V, H>(&self, request: Request<OwnedView<V>>, handler: H) -> Response<ReplyStream>
    where
        V: 'static,
        H: AsyncFnOnce(&Self, &OwnedView<V>, &TaskReplies) -> Result<(), Status> + 'static,
    {
        let (service, request) = (self.clone(), request.into_inner());
        Response::new(stream_replies(|replies| async move {
            handler(&service, &request, &replies).await
        }))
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

impl<D: ShardDirector + 'static> OxiaClient for ClientService<D> {
    type GetShardAssignmentsStream = ReplyStream;

    /// Sends the client the assignments of the namespace that it asks for, then each new version of
    /// them, until the server closes.
    async fn get_shard_assignments(
        &self,
        request: Request<RequestView<ShardAssignmentsRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        let assignments = Rc::clone(&self.assignments);
        Ok(Response::new(stream_replies(|replies| async move {
            let peer = request.remote_addr().map(tracing::field::display);
            let namespace = request.get_ref().reborrow().namespace;
            tracing::debug!(peer, namespace = %namespace.escape_ascii(), "Shard assignments requests");
            // Only for a server without a coordinator: in a cluster, the assignments name the leaders
            let leader = || leader_of_initial_shards(request.extensions().get());
            let updates = assignments.register_for_updates(namespace, leader);
            let mut updates = updates.inspect_err(|error| {
                tracing::warn!(peer, %error, "Failed to add client for shards assignments notifications");
            })?;
            while let Some(assignments) = updates.next().await {
                replies.send(assignments).await;
            }
            Ok(())
        })))
    }

    async fn write(&self, request: Request<WriteRequest>) -> Result<Response<Bytes>, Status> {
        let request = request.into_inner();
        check_keys(&request)?;
        let shard = require_shard(request.shard)?;
        let failed = |error| self.complain("Failed to perform write operation", shard, error);
        let leader = self.director.get_leader(shard).map_err(failed)?;
        let written = leader.write(request).await.map_err(failed)?;
        let response = written.await.map_err(failed)?;
        Ok(Response::new(response.encode_to_bytes()))
    }

    type WriteStreamStream = ReplyStream;

    /// The shard is in the `shard-id` header. As Go, which reads it for its logs, the call must also
    /// name its `namespace`.
    async fn write_stream(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        let headers = request.metadata().as_ref();
        let shard = read_header_int64(headers, METADATA_SHARD_ID)?;
        read_header(headers, METADATA_NAMESPACE)?;
        let (service, writes) = (self.clone(), request.into_inner());
        let written = stream_apart(
            &self.tasks,
            writes,
            WRITES_AHEAD,
            // The shard takes the writes only while there is room for a response: as many as it takes at
            // once, so that a client may send them all before it reads the first
            MAX_WRITE_STREAM_PENDING_WRITES,
            |requests, replies| async move {
                let message = "Failed to perform write operation";
                let leader = service.director.get_leader(shard);
                let leader = leader.map_err(|error| service.complain(message, shard, error))?;
                let requests = stream::try_unfold(requests, async |mut requests| {
                    let request = requests.next().await.map_err(ShardError::from)?;
                    request.as_ref().map_or(Ok(()), check_keys)?;
                    Ok::<_, WritingFailed>(request.map(|request| (request, requests)))
                });
                let responses = leader.write_stream(requests).await;
                let mut responses =
                    responses.map_err(|error| service.complain(message, shard, error))?;
                let writing = async {
                    while let Some(response) = responses.try_next().await? {
                        let sent = replies.send(response.encode_to_vec()).await;
                        sent.map_err(ShardError::from)?;
                    }
                    Ok(())
                };
                let written = tokio::select! {
                    biased;
                    // The other may wait for a write that no follower takes
                    () = replies.client_gone() => Err(ShardError::from(ClientGone).into()),
                    written = writing => written,
                };
                written.map_err(|error| match error {
                    WritingFailed::Request(status) => complain(message, status),
                    // It may not lead, and the client then hears who does
                    WritingFailed::Shard(error) => service.complain(message, shard, error),
                })
            },
        );
        Ok(Response::new(written))
    }

    type ReadStream = ReplyStream;

    async fn read(
        &self,
        request: Request<RequestView<ReadRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        Ok(self.stream(request, async |service, request, replies| {
            let request = request.reborrow();
            let shard = require_shard(request.shard)?;
            let read: Result<(), ShardError> = async {
                let leader = service.director.get_leader(shard)?;
                let mut gets = leader.read(request).await?;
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
            read.map_err(|error| service.complain("Failed to perform read operation", shard, error))
        }))
    }

    type ListStream = ReplyStream;

    async fn list(
        &self,
        request: Request<RequestView<ListRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        Ok(self.stream(request, async |service, request, replies| {
            let request = request.reborrow();
            let shard = require_shard(request.shard)?;
            let listed: Result<(), ShardError> = async {
                let leader = service.director.get_leader(shard)?;
                let mut keys = leader.list(request).await?;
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
            listed
                .map_err(|error| service.complain("Failed to perform list operation", shard, error))
        }))
    }

    type RangeScanStream = ReplyStream;

    async fn range_scan(
        &self,
        request: Request<RequestView<RangeScanRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        Ok(self.stream(request, async |service, request, replies| {
            let request = request.reborrow();
            let shard = require_shard(request.shard)?;
            let scanned: Result<(), ShardError> = async {
                let leader = service.director.get_leader(shard)?;
                let mut records = leader.range_scan(request).await?;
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
            scanned.map_err(|error| {
                service.complain("Failed to perform range scan operation", shard, error)
            })
        }))
    }

    type GetSequenceUpdatesStream = ReplyStream;

    /// Sends the last key of a sequence, each time that it changes. The updates end with the
    /// leader: the client asks the next one.
    async fn get_sequence_updates(
        &self,
        request: Request<RequestView<GetSequenceUpdatesRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        Ok(self.stream(request, async |service, request, replies| {
            let request = request.reborrow();
            let shard = request.shard;
            tracing::debug!(shard, "Get sequence update request");
            let served: Result<(), ShardError> = async {
                let leader = service.director.get_leader(shard)?;
                let mut last_keys = leader.sequence_updates(request.key).await?;
                let mut response = GetSequenceUpdatesResponse::default();
                while let Some(key) = last_keys.next().await {
                    response.highest_sequence_key.clear();
                    response.highest_sequence_key.extend_from_slice(key);
                    replies.send(response.encode_to_vec()).await;
                }
                Ok(())
            }
            .await;
            served.map_err(|error| {
                service.complain("Failed to handle sequence updates request", shard, error)
            })
        }))
    }

    type GetNotificationsStream = ReplyStream;

    /// Sends the notifications after the offset of the request, until the leader ends.
    async fn get_notifications(
        &self,
        request: Request<RequestView<NotificationsRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        Ok(self.stream(request, async |service, request, replies| {
            let request = request.reborrow();
            let shard = request.shard;
            tracing::debug!(shard, "Get notifications");
            let served: Result<(), ShardError> = async {
                let leader = service.director.get_leader(shard)?;
                let after = request.start_offset_exclusive;
                let mut notifications = leader.notifications(after).await?;
                loop {
                    // The codec sends the encoded batches as they are
                    let (_, batch) = notifications.next().await?;
                    replies.send(batch.to_vec()).await;
                }
            }
            .await;
            served.map_err(|error| {
                service.complain("Failed to handle notifications request", shard, error)
            })
        }))
    }

    async fn create_session(
        &self,
        request: Request<RequestView<CreateSessionRequest>>,
    ) -> Result<Response<Bytes>, Status> {
        let request = request.get_ref().reborrow();
        let (shard, timeout_ms) = (request.shard, request.session_timeout_ms);
        let failed = |error| self.complain("Failed to create session", shard, error);
        let leader = self.director.get_leader(shard).map_err(failed)?;
        let created = leader.create_session(timeout_ms, request.client_identity);
        let response = CreateSessionResponse {
            session_id: created.await.map_err(failed)?,
            ..CreateSessionResponse::default()
        };
        Ok(Response::new(response.encode_to_bytes()))
    }

    async fn keep_alive(
        &self,
        request: Request<RequestView<SessionHeartbeat>>,
    ) -> Result<Response<Bytes>, Status> {
        let request = request.get_ref().reborrow();
        let (shard, session) = (request.shard, request.session_id);
        tracing::debug!(shard, session, "Session keep alive");
        let kept = async { self.director.get_leader(shard)?.keep_alive(session).await }.await;
        kept.map_err(|error| self.complain("Failed to listen to heartbeats", shard, error))?;
        Ok(Response::new(
            KeepAliveResponse::default().encode_to_bytes(),
        ))
    }

    async fn close_session(
        &self,
        request: Request<RequestView<CloseSessionRequest>>,
    ) -> Result<Response<Bytes>, Status> {
        let request = request.get_ref().reborrow();
        let (shard, session) = (request.shard, request.session_id);
        let closed = async {
            self.director
                .get_leader(shard)?
                .close_session(session)
                .await
        }
        .await;
        closed.map_err(|error| match error {
            ShardError::SessionNotFound => Status::from(error),
            error => self.complain("Failed to close session", shard, error),
        })?;
        Ok(Response::new(
            CloseSessionResponse::default().encode_to_bytes(),
        ))
    }
}

/// Why a stream of writes ended before its last response.
enum WritingFailed {
    /// A request of the client isn't valid, or its stream failed.
    Request(Status),
    /// The shard refused a write, or the client is gone.
    Shard(ShardError),
}

impl From<Status> for WritingFailed {
    fn from(status: Status) -> Self {
        WritingFailed::Request(status)
    }
}

impl From<ShardError> for WritingFailed {
    fn from(error: ShardError) -> Self {
        WritingFailed::Shard(error)
    }
}

/// The shard of a call that must name it.
fn require_shard(shard: Option<i64>) -> Result<i64, Status> {
    shard.ok_or_else(|| Status::invalid_argument("shard id is required"))
}

fn check_keys(request: &WriteRequest) -> Result<(), Status> {
    let checked = request.validate_keys();
    checked.map_err(|error| Status::invalid_argument(format!("oxia: {error}")))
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
#[path = "../../test/data/handler/client/mod.rs"]
mod tests;
