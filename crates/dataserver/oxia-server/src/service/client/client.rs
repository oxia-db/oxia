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

use bytes::Bytes;
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use grpc_compio::{Request, Response, Status};
use oxia_dsapi::stream::{ReplyStream, TaskReplies, stream_apart, stream_replies};
use oxia_dscp::handler::get_shard_assignments;
use oxia_dscp::slots::Data;
use oxia_dsdp::error::ShardError;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_dsdp::shard::ShardHandle;
use oxia_dsdp::shard::director::{LeaderLookup, ShardDirector};
use oxia_dsdp::shard::term::Role;
use oxia_error::{Code, LeaderHint, ProtocolError};
use oxia_proto::services::v1::oxia_client_server::OxiaClient;
use roble::Fs;

use super::{notifications, reads, sessions, writes};
use crate::service::change;
use crate::service::checks::{AuthorityRefusal, CalledAuthority};

/// The writes of a stream that wait for the shard, besides those that it has
/// appended.
const WRITES_AHEAD: usize = 64;

/// The service of the clients on a data slot.
#[derive(Debug)]
pub(crate) struct ClientService<F: Fs + 'static, R: ReplicationRpc + 'static> {
    slot_ctx: SlotContext<Data<F, R>>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ClientService<F, R> {
    /// The service of the calls that the slot of `slot_ctx` runs.
    #[must_use]
    pub(crate) fn new(slot_ctx: SlotContext<Data<F, R>>) -> Self {
        ClientService { slot_ctx }
    }

    /// The replies of `handler` to `request`, which it makes as the client
    /// takes them, and no more once the client is gone.
    fn stream<H>(
        &self,
        request: Request<Bytes>,
        handler: H,
    ) -> Result<Response<ReplyStream>, Status>
    where
        H: AsyncFnOnce(&ShardDirector<F, R>, &[u8], &TaskReplies) -> Result<(), Status> + 'static,
    {
        refuse_authority(&request, request.get_ref())?;
        let director = Rc::clone(self.slot_ctx.local().director());
        let message = request.into_inner();
        Ok(Response::new(stream_replies(|replies| async move {
            handler(&director, &message, &replies).await
        })))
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
        change(&self.slot_ctx, request, writes::write).await
    }

    type WriteStreamStream = ReplyStream;

    async fn write_stream(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<ReplyStream>, Status> {
        let slot = self.slot_ctx.local();
        let director = Rc::clone(slot.director());
        let shard = writes::write_stream_shard(request.metadata().as_ref())?;
        refuse_authority(&request, &[])?;
        let writes = request.into_inner();
        Ok(Response::new(stream_apart(
            slot.runtime(),
            writes,
            WRITES_AHEAD,
            |requests, replies| async move {
                writes::write_stream(&director, shard, requests, replies).await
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
        change(&self.slot_ctx, request, sessions::create_session).await
    }

    async fn keep_alive(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let director = self.slot_ctx.local().director();
        let answer = sessions::keep_alive(director, request.get_ref());
        answer.await.map(Response::new)
    }

    async fn close_session(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        change(&self.slot_ctx, request, sessions::close_session).await
    }
}

/// The shard of a call of a client, and where its clients find its leader if this
/// server's isn't.
pub(super) struct Called<'a, F: Fs + 'static, R: ReplicationRpc + 'static> {
    pub(super) shard: Rc<ShardHandle<F, R>>,
    assignments: &'a dyn LeaderLookup,
}

impl<'a, F: Fs + 'static, R: ReplicationRpc + 'static> Called<'a, F, R> {
    /// The shard `shard`, for a call that must name its shard, as Go's `resolveLeader`. If
    /// it isn't on this core, the status has the leader that the assignments name.
    pub(super) fn find(
        director: &'a ShardDirector<F, R>,
        shard: Option<i64>,
    ) -> Result<Self, Status> {
        let id = shard.ok_or_else(|| Status::new(Code::InvalidArgument, "shard id is required"))?;
        let assignments = director.assignments();
        match director.leader(id) {
            Ok(shard) => Ok(Called { shard, assignments }),
            Err(ShardError::NotLeader { .. }) => Err(not_leader(id, assignments)),
            Err(error) => Err(error.into()),
        }
    }

    /// The status of `error`, of a call that failed `message`, which it logs. The clients
    /// of a shard that another member leads get the leader that the assignments name, as
    /// Go's `resolveLeader` gives it: not those of one that has no leader yet, or whose
    /// writes are frozen for a split, as they wait for the next assignments.
    pub(super) fn complain(&self, message: &str, error: ShardError) -> Status {
        match error {
            ShardError::NotLeader {
                role: Role::NotMember | Role::Follower,
            } => not_leader(self.shard.shard(), self.assignments),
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

/// `ErrNodeIsNotLeader`, for `shard`, with the leader that the `assignments`
/// name, if any, as Go's `resolveLeader` gives it on the public port.
fn not_leader(shard: i64, assignments: &dyn LeaderLookup) -> Status {
    let leader = assignments.leader(shard).unwrap_or_default();
    let leader = String::from_utf8_lossy(&leader);
    let hint = LeaderHint {
        shard,
        leader: &leader,
    };
    ProtocolError::NodeIsNotLeader.status(ProtocolError::NodeIsNotLeader.to_string(), Some(hint))
}

#[cfg(test)]
#[path = "../../test/service/client/client.rs"]
mod tests;
