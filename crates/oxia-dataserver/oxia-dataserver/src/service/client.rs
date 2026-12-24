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

//! `OxiaClient`, the service of the clients, on the public port.

use std::rc::Rc;

use bytes::Bytes;
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use grpc_compio::{Request, Response, Status};
use oxia_dsapi::stream::{ReplyStream, TaskReplies, stream_apart, stream_replies};
use oxia_dscp::handler::get_shard_assignments;
use oxia_dscp::slots::Data;
use oxia_dsdp::controller::shard_director::ShardDirector;
use oxia_dsdp::handler::public;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_proto::services::v1::oxia_client_server::OxiaClient;
use roble::Fs;

use super::change::change;
use super::checks::{AuthorityRefusal, CalledAuthority};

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
        let peer = request.remote_addr();
        let message = request.into_inner();
        Ok(Response::new(stream_replies(|replies| async move {
            let authority = authority.as_deref();
            get_shard_assignments(&assignments, authority, peer, &message, &replies).await
        })))
    }

    async fn write(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        refuse_authority(&request, request.get_ref())?;
        change(&self.slot_ctx, request, public::write).await
    }

    type WriteStreamStream = ReplyStream;

    async fn write_stream(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<ReplyStream>, Status> {
        let director = Rc::clone(self.slot_ctx.local().director());
        let runtime = director.runtime().clone();
        let shard = public::write_stream_shard(request.metadata().as_ref())?;
        refuse_authority(&request, &[])?;
        let writes = request.into_inner();
        Ok(Response::new(stream_apart(
            &runtime,
            writes,
            WRITES_AHEAD,
            |requests, replies| async move {
                public::write_stream(&director, shard, requests, replies).await
            },
        )))
    }

    type ReadStream = ReplyStream;

    async fn read(&self, request: Request<Bytes>) -> Result<Response<ReplyStream>, Status> {
        self.stream(request, public::read)
    }

    type ListStream = ReplyStream;

    async fn list(&self, request: Request<Bytes>) -> Result<Response<ReplyStream>, Status> {
        self.stream(request, public::list)
    }

    type RangeScanStream = ReplyStream;

    async fn range_scan(&self, request: Request<Bytes>) -> Result<Response<ReplyStream>, Status> {
        self.stream(request, public::range_scan)
    }

    type GetSequenceUpdatesStream = ReplyStream;

    async fn get_sequence_updates(
        &self,
        request: Request<Bytes>,
    ) -> Result<Response<ReplyStream>, Status> {
        self.stream(request, public::get_sequence_updates)
    }

    type GetNotificationsStream = ReplyStream;

    async fn get_notifications(
        &self,
        request: Request<Bytes>,
    ) -> Result<Response<ReplyStream>, Status> {
        self.stream(request, public::get_notifications)
    }

    async fn create_session(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        change(&self.slot_ctx, request, public::create_session).await
    }

    async fn keep_alive(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let director = self.slot_ctx.local().director();
        let answer = public::keep_alive(director, request.get_ref());
        answer.await.map(Response::new)
    }

    async fn close_session(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        change(&self.slot_ctx, request, public::close_session).await
    }
}
