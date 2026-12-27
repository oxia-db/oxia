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

//! The handlers of the calls: each runs a request on the leader of its shard, and encodes the
//! answer.

use std::rc::Rc;

use buffa::Message;
use buffa::types::bytes_encoded_len;
use bytes::Bytes;
use grpc_compio::{Request, Status};
use oxia_ctl::SlotAssignments;
use oxia_error::{Code, LeaderHint, ProtocolError};
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequest, CloseSessionResponse, CreateSessionRequest, CreateSessionResponse,
    GetSequenceUpdatesRequest, GetSequenceUpdatesResponse, KeepAliveResponse, ListRequest,
    ListResponse, NotificationsRequest, RangeScanRequest, RangeScanResponse, ReadRequest,
    ReadResponse, SessionHeartbeat, ShardAssignmentsRequest, WriteRequest, WriteResponse,
};
use oxia_proto::services::RequestView;
use oxia_rpc::authority;
use oxia_rpc::error::AuthorityError;
use oxia_shard::error::ShardError;
use oxia_shard::replication::{Replies, Requests};
use oxia_shard::{Promise, Role, Shard, ShardDirector, ShardReader, ShardSession, ShardWriter};
use tokio::sync::mpsc;

use crate::slot::data::port::CalledAuthority;
use crate::slot::data::service::stream::{Batches, TaskReplies};

/// The writes of a stream that wait for the client to take their responses.
pub(super) const MAX_WRITE_STREAM_PENDING_WRITES: usize = 1024;

/// How many records, or how many bytes, fill a message of a read.
pub(super) const MAX_TOTAL_SCAN_BATCH_COUNT: usize = 1000;
pub(super) const MAX_TOTAL_LIST_KEY_SIZE: usize = 2 << (10 * 2);
pub(super) const MAX_TOTAL_READ_VALUE_SIZE: usize = 2 << (10 * 2);

/// The handlers of the calls, which outlive them.
#[derive(Debug)]
pub(super) struct Handlers<D: ShardDirector + 'static> {
    pub(super) director: Rc<D>,
    /// They name the leaders of the shards that the slot doesn't lead.
    pub(super) assignments: Rc<SlotAssignments>,
}

impl<D: ShardDirector + 'static> Handlers<D> {
    /// The shard `id`, which leads.
    fn leader(&self, id: i64) -> Result<Rc<D::Shard>, ShardError> {
        self.director.get(id, Some(Role::Leader))
    }

    pub(super) async fn write(&self, request: WriteRequest) -> Result<Bytes, Status> {
        check_keys(&request)?;
        let shard = require_shard(request.shard)?;
        let failed = |error| self.complain("Failed to perform write operation", shard, error);
        let leader = self.leader(shard).map_err(failed)?;
        let written = leader.write(request).await.map_err(failed)?;
        Ok(written.await.map_err(failed)?.encode_to_bytes())
    }

    /// The writes of a stream are answered in their order. A client that doesn't take the
    /// responses has to stop sending, as Go's write stream takes a slot for a response before
    /// it writes.
    pub(super) async fn write_stream(
        &self,
        shard: i64,
        mut requests: Requests<WriteRequest>,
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
                let Some(request) = requests.next().await? else {
                    break;
                };
                check_keys(&request)?;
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

    pub(super) async fn read(
        &self,
        request: &RequestView<ReadRequest>,
        replies: &TaskReplies,
    ) -> Result<(), Status> {
        let request = request.reborrow();
        let shard = require_shard(request.shard)?;
        let read: Result<(), ShardError> = async {
            let leader = self.leader(shard)?;
            let _ends = leader.end_on_close(replies.call())?;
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
        read.map_err(|error| self.complain("Failed to perform read operation", shard, error))
    }

    pub(super) async fn list(
        &self,
        request: &RequestView<ListRequest>,
        replies: &TaskReplies,
    ) -> Result<(), Status> {
        let request = request.reborrow();
        let shard = require_shard(request.shard)?;
        let listed: Result<(), ShardError> = async {
            let leader = self.leader(shard)?;
            let _ends = leader.end_on_close(replies.call())?;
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
        listed.map_err(|error| self.complain("Failed to perform list operation", shard, error))
    }

    pub(super) async fn range_scan(
        &self,
        request: &RequestView<RangeScanRequest>,
        replies: &TaskReplies,
    ) -> Result<(), Status> {
        let request = request.reborrow();
        let shard = require_shard(request.shard)?;
        let scanned: Result<(), ShardError> = async {
            let leader = self.leader(shard)?;
            let _ends = leader.end_on_close(replies.call())?;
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
        scanned
            .map_err(|error| self.complain("Failed to perform range scan operation", shard, error))
    }

    /// Sends the last key of a sequence, each time that it changes. The updates end with the
    /// leader: the client asks the next one.
    pub(super) async fn get_sequence_updates(
        &self,
        request: &RequestView<GetSequenceUpdatesRequest>,
        replies: &TaskReplies,
    ) -> Result<(), Status> {
        let request = request.reborrow();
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
    pub(super) async fn get_notifications(
        &self,
        request: &RequestView<NotificationsRequest>,
        replies: &TaskReplies,
    ) -> Result<(), Status> {
        let request = request.reborrow();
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

    pub(super) async fn create_session(
        &self,
        request: &RequestView<CreateSessionRequest>,
    ) -> Result<Bytes, Status> {
        let request = request.reborrow();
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

    pub(super) async fn keep_alive(
        &self,
        request: &RequestView<SessionHeartbeat>,
    ) -> Result<Bytes, Status> {
        let request = request.reborrow();
        let (shard, session) = (request.shard, request.session_id);
        tracing::debug!(shard, session, "Session keep alive");
        let kept = async { self.leader(shard)?.keep_alive(session).await }.await;
        kept.map_err(|error| self.complain("Failed to listen to heartbeats", shard, error))?;
        Ok(KeepAliveResponse::default().encode_to_bytes())
    }

    pub(super) async fn close_session(
        &self,
        request: &RequestView<CloseSessionRequest>,
    ) -> Result<Bytes, Status> {
        let request = request.reborrow();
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

/// Sends the client of `request` the `assignments` of the namespace that it asks for, then each
/// new version of them, until the server closes.
pub(super) async fn get_shard_assignments(
    assignments: &SlotAssignments,
    request: &Request<RequestView<ShardAssignmentsRequest>>,
    replies: &TaskReplies,
) -> Result<(), Status> {
    let peer = request.remote_addr().map(tracing::field::display);
    let authority = request.extensions().get();
    let authority = authority.and_then(|CalledAuthority(authority)| authority.as_deref());
    let namespace = request.get_ref().reborrow().namespace;
    tracing::debug!(peer, namespace = %namespace.escape_ascii(), "Shard assignments requests");
    let updates =
        assignments.register_for_updates(namespace, || leader_of_initial_shards(authority));
    let mut updates = updates.inspect_err(|error| {
        tracing::warn!(peer, %error, "Failed to add client for shards assignments notifications");
    })?;
    while let Some(assignments) = updates.next().await {
        replies.send(assignments).await;
    }
    Ok(())
}

/// The leader of the initial shards of the server, as a client gets it: the `authority` that it
/// connected to.
///
/// # Errors
///
/// As in Go, `Internal` for a request without an authority, and `InvalidArgument` for one that
/// isn't a `host:port` pair.
fn leader_of_initial_shards(authority: Option<&str>) -> Result<Vec<u8>, Status> {
    let leader = authority::from_header(authority).map_err(|error| match error {
        AuthorityError::NotIdentified => Status::internal("oxia: authority not identified"),
        error => Status::invalid_argument(format!("oxia: invalid authority address: {error}")),
    })?;
    Ok(leader.as_bytes().to_vec())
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
pub(super) fn complain(message: &str, error: impl Into<Status>) -> Status {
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
