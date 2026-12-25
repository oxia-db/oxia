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

//! The service of the clients, and what the handlers of its calls share.

use std::rc::Rc;

use buffa::Message;
use bytes::Bytes;
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use grpc_compio::{Request, Response, Status};
use oxia_dsapi::assignment::ShardAssignmentsDispatcher;
use oxia_dsapi::error::decode_error;
use oxia_dsapi::stream::{
    ReplySink, ReplyStream, TaskReplies, run_to_end, stream_apart, stream_replies,
};
use oxia_dscp::slots::Data;
use oxia_dsdp::error::ShardError;
use oxia_dsdp::rpc::ReplicationRpc;
use oxia_dsdp::shard::ShardHandle;
use oxia_dsdp::shard::director::ShardDirector;
use oxia_dsdp::shard::term::Role;
use oxia_error::{Code, LeaderHint, ProtocolError};
use oxia_proto::io::oxia::proto::v1::ShardAssignmentsRequest;
use oxia_proto::services::v1::oxia_client_server::OxiaClient;
use roble::Fs;

use super::{notifications, reads, sessions, writes};
use crate::route::{AuthorityRefusal, CalledAuthority};

/// The writes of a stream that wait for the shard, besides those that it has
/// appended.
const WRITES_AHEAD: usize = 64;

/// The service of the clients on a data slot.
#[derive(Debug)]
pub(crate) struct ClientService<F: Fs + 'static, R: ReplicationRpc + 'static> {
    slot_ctx: SlotContext<Data<F, R>>,
    leaders: Rc<Leaders<F, R>>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ClientService<F, R> {
    /// The service of the calls that the slot of `slot_ctx` runs.
    #[must_use]
    pub(crate) fn new(slot_ctx: SlotContext<Data<F, R>>) -> Self {
        let slot = slot_ctx.local();
        let leaders = Leaders::new(Rc::clone(slot.director()), Rc::clone(slot.assignments()));
        ClientService {
            leaders: Rc::new(leaders),
            slot_ctx,
        }
    }

    /// The replies of `handler` to `request`, which it makes as the client
    /// takes them, and no more once the client is gone.
    fn stream<H>(
        &self,
        request: Request<Bytes>,
        handler: H,
    ) -> Result<Response<ReplyStream>, Status>
    where
        H: AsyncFnOnce(&Leaders<F, R>, &[u8], &TaskReplies) -> Result<(), Status> + 'static,
    {
        refuse_authority(&request, request.get_ref())?;
        let leaders = Rc::clone(&self.leaders);
        let message = request.into_inner();
        Ok(Response::new(stream_replies(|replies| async move {
            handler(&leaders, &message, &replies).await
        })))
    }

    /// The answer of `handler` to `request`. The handler runs to its end, even
    /// once the client is gone: a change doesn't stop halfway.
    async fn change<H>(
        &self,
        request: Request<Bytes>,
        handler: H,
    ) -> Result<Response<Bytes>, Status>
    where
        H: AsyncFnOnce(&Leaders<F, R>, &[u8]) -> Result<Bytes, Status> + 'static,
    {
        let leaders = Rc::clone(&self.leaders);
        let message = request.into_inner();
        let handled = async move { handler(&leaders, &message).await };
        let changed = run_to_end(self.slot_ctx.local().runtime(), handled).await;
        changed.map(Response::new)
    }
}

/// The refusal of the authority of `request`, whose message is `message`, that
/// the layer of the port left to the service, once the call names its shard:
/// the handler refuses one that doesn't first, as Go's does.
fn refuse_authority<T>(request: &Request<T>, message: &[u8]) -> Result<(), Status> {
    let Some(AuthorityRefusal { status, method }) = request.extensions().get() else {
        return Ok(());
    };
    match method.find_shard(request.metadata().as_ref(), message) {
        Some(_) => Err(status.clone()),
        None => Ok(()),
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> OxiaClient for ClientService<F, R> {
    type GetShardAssignmentsStream = ReplyStream;

    async fn get_shard_assignments(
        &self,
        request: Request<Bytes>,
    ) -> Result<Response<ReplyStream>, Status> {
        let assignments = Rc::clone(self.slot_ctx.local().assignments());
        let authority = request.extensions().get::<CalledAuthority>().cloned();
        let authority = authority.and_then(|CalledAuthority(authority)| authority);
        let message = request.into_inner();
        Ok(Response::new(stream_replies(|replies| async move {
            get_shard_assignments(&assignments, authority.as_deref(), &message, &replies).await
        })))
    }

    async fn write(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        refuse_authority(&request, request.get_ref())?;
        self.change(request, writes::write).await
    }

    type WriteStreamStream = ReplyStream;

    async fn write_stream(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<ReplyStream>, Status> {
        let shard = writes::write_stream_shard(request.metadata().as_ref())?;
        refuse_authority(&request, &[])?;
        let leaders = Rc::clone(&self.leaders);
        let writes = request.into_inner();
        Ok(Response::new(stream_apart(
            self.slot_ctx.local().runtime(),
            writes,
            WRITES_AHEAD,
            |requests, replies| async move {
                writes::write_stream(&leaders, shard, requests, replies).await
            },
        )))
    }

    type ReadStream = ReplyStream;

    async fn read(&self, request: Request<Bytes>) -> Result<Response<ReplyStream>, Status> {
        self.stream(request, reads::read)
    }

    type ListStream = ReplyStream;

    async fn list(&self, request: Request<Bytes>) -> Result<Response<ReplyStream>, Status> {
        self.stream(request, reads::list)
    }

    type RangeScanStream = ReplyStream;

    async fn range_scan(&self, request: Request<Bytes>) -> Result<Response<ReplyStream>, Status> {
        self.stream(request, reads::range_scan)
    }

    type GetSequenceUpdatesStream = ReplyStream;

    async fn get_sequence_updates(
        &self,
        request: Request<Bytes>,
    ) -> Result<Response<ReplyStream>, Status> {
        self.stream(request, notifications::get_sequence_updates)
    }

    type GetNotificationsStream = ReplyStream;

    async fn get_notifications(
        &self,
        request: Request<Bytes>,
    ) -> Result<Response<ReplyStream>, Status> {
        self.stream(request, notifications::get_notifications)
    }

    async fn create_session(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.change(request, sessions::create_session).await
    }

    async fn keep_alive(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let answer = sessions::keep_alive(&self.leaders, request.get_ref());
        answer.await.map(Response::new)
    }

    async fn close_session(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.change(request, sessions::close_session).await
    }
}

/// Serves `GetShardAssignments`: sends the client that asks with `message`, on
/// `authority`, the `assignments` of its namespace, then each new version of
/// them, until the server closes.
pub(super) async fn get_shard_assignments(
    assignments: &ShardAssignmentsDispatcher,
    authority: Option<&str>,
    message: &[u8],
    replies: &impl ReplySink,
) -> Result<(), Status> {
    let request = ShardAssignmentsRequest::decode_from_slice(message).map_err(decode_error)?;
    tracing::debug!(
        namespace = %request.namespace.escape_ascii(),
        "Shard assignments requests"
    );
    let updates = assignments.register_for_updates(&request.namespace, authority);
    let mut updates = updates.inspect_err(|error| {
        tracing::warn!(
            %error,
            "Failed to add client for shards assignments notifications"
        );
    })?;
    while let Some(assignments) = updates.next().await {
        replies.send(assignments.encode_to_vec()).await?;
    }
    Ok(())
}

/// Where the calls of the clients find the leaders of their shards, as Go's
/// `resolveLeader`: among the shards of the slot, or else at the address that the
/// assignments name.
#[derive(Debug)]
pub(super) struct Leaders<F: Fs + 'static, R: ReplicationRpc + 'static> {
    director: Rc<ShardDirector<F, R>>,
    assignments: Rc<ShardAssignmentsDispatcher>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Leaders<F, R> {
    pub(super) fn new(
        director: Rc<ShardDirector<F, R>>,
        assignments: Rc<ShardAssignmentsDispatcher>,
    ) -> Self {
        Leaders {
            director,
            assignments,
        }
    }

    /// The shard `shard`, for a call that must name its shard. If it isn't on this slot,
    /// the status has the leader that the assignments name.
    pub(super) fn find(&self, shard: Option<i64>) -> Result<Called<'_, F, R>, Status> {
        let id = shard.ok_or_else(|| Status::new(Code::InvalidArgument, "shard id is required"))?;
        match self.director.leader(id) {
            Ok(shard) => Ok(Called {
                shard,
                leaders: self,
            }),
            Err(ShardError::NotLeader { .. }) => Err(self.not_leader(id)),
            Err(error) => Err(error.into()),
        }
    }

    /// `ErrNodeIsNotLeader`, for `shard`, with the leader that the assignments name, if
    /// any.
    fn not_leader(&self, shard: i64) -> Status {
        let leader = self.assignments.leader(shard).unwrap_or_default();
        let leader = String::from_utf8_lossy(&leader);
        let hint = LeaderHint {
            shard,
            leader: &leader,
        };
        let error = ProtocolError::NodeIsNotLeader;
        error.status(error.to_string(), Some(hint))
    }
}

/// The shard of a call of a client.
pub(super) struct Called<'a, F: Fs + 'static, R: ReplicationRpc + 'static> {
    pub(super) shard: Rc<ShardHandle<F, R>>,
    leaders: &'a Leaders<F, R>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Called<'_, F, R> {
    /// The status of `error`, of a call that failed `message`, which it logs. The clients
    /// of a shard that another member leads get the leader that the assignments name: not
    /// those of one that has no leader yet, or whose writes are frozen for a split, as they
    /// wait for the next assignments.
    pub(super) fn complain(&self, message: &str, error: ShardError) -> Status {
        match error {
            ShardError::NotLeader {
                role: Role::NotMember | Role::Follower,
            } => self.leaders.not_leader(self.shard.shard()),
            error => complain(message, error),
        }
    }
}

/// The status of `error`, which is logged, as Go's `complain`: not at all
/// for a call that its client cancelled, and at debug level for the
/// failures that redirect the client to another node.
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

#[cfg(test)]
#[path = "../../test/service/client/client.rs"]
mod tests;
