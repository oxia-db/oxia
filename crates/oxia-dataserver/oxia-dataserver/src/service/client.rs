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
use oxia_dsapi::headers::{METADATA_NAMESPACE, METADATA_SHARD_ID, read_header, read_header_int64};
use oxia_dsapi::stream::{Replies, ReplyStream, run_to_end, stream_apart, stream_replies};
use oxia_dscp::handler::get_shard_assignments;
use oxia_dscp::slots::Data;
use oxia_dsdp::controller::shard_director::ShardDirector;
use oxia_dsdp::handler::public::{
    close_session, create_session, get_notifications, get_sequence_updates, keep_alive, list,
    range_scan, read, write, write_stream,
};
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_proto::services::v1::oxia_client_server::OxiaClient;
use roble::Fs;

use super::checks::CalledAuthority;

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
    pub(crate) fn new(slot_ctx: SlotContext<Data<F, R>>) -> Self {
        ClientService { slot_ctx }
    }

    fn director(&self) -> Rc<ShardDirector<F, R>> {
        Rc::clone(self.slot_ctx.local().director())
    }

    /// The replies of `handler` to `request`, as it reads the shard.
    fn stream<H>(&self, request: Request<Bytes>, handler: H) -> Response<ReplyStream>
    where
        H: AsyncFnOnce(&ShardDirector<F, R>, &[u8], &Replies) -> Result<(), Status> + 'static,
    {
        let director = self.director();
        let message = request.into_inner();
        Response::new(stream_replies(|replies| async move {
            handler(&director, &message, &replies).await
        }))
    }

    /// The answer of `handler` to `request`, once it has changed the shard.
    async fn change<H>(
        &self,
        request: Request<Bytes>,
        handler: H,
    ) -> Result<Response<Bytes>, Status>
    where
        H: AsyncFnOnce(&ShardDirector<F, R>, &[u8]) -> Result<Bytes, Status> + 'static,
    {
        let director = self.director();
        let runtime = director.runtime().clone();
        let message = request.into_inner();
        let changed = run_to_end(&runtime, async move { handler(&director, &message).await });
        changed.await.map(Response::new)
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
        self.change(request, async |director, message| {
            write(director, message).await
        })
        .await
    }

    type WriteStreamStream = ReplyStream;

    async fn write_stream(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<ReplyStream>, Status> {
        let director = self.director();
        let runtime = director.runtime().clone();
        let headers = request.metadata().clone().into_headers();
        let shard = read_header_int64(&headers, METADATA_SHARD_ID)?;
        // As Go, which reads it for its logs
        read_header(&headers, METADATA_NAMESPACE)?;
        let writes = request.into_inner();
        Ok(Response::new(stream_apart(
            &runtime,
            writes,
            WRITES_AHEAD,
            |requests, replies| async move { write_stream(&director, shard, requests, replies).await },
        )))
    }

    type ReadStream = ReplyStream;

    async fn read(&self, request: Request<Bytes>) -> Result<Response<ReplyStream>, Status> {
        Ok(self.stream(request, async |director, message, replies| {
            read(director, message, replies).await
        }))
    }

    type ListStream = ReplyStream;

    async fn list(&self, request: Request<Bytes>) -> Result<Response<ReplyStream>, Status> {
        Ok(self.stream(request, async |director, message, replies| {
            list(director, message, replies).await
        }))
    }

    type RangeScanStream = ReplyStream;

    async fn range_scan(&self, request: Request<Bytes>) -> Result<Response<ReplyStream>, Status> {
        Ok(self.stream(request, async |director, message, replies| {
            range_scan(director, message, replies).await
        }))
    }

    type GetSequenceUpdatesStream = ReplyStream;

    async fn get_sequence_updates(
        &self,
        request: Request<Bytes>,
    ) -> Result<Response<ReplyStream>, Status> {
        Ok(self.stream(request, async |director, message, replies| {
            get_sequence_updates(director, message, replies).await
        }))
    }

    type GetNotificationsStream = ReplyStream;

    async fn get_notifications(
        &self,
        request: Request<Bytes>,
    ) -> Result<Response<ReplyStream>, Status> {
        Ok(self.stream(request, async |director, message, replies| {
            get_notifications(director, message, replies).await
        }))
    }

    async fn create_session(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.change(request, async |director, message| {
            create_session(director, message).await
        })
        .await
    }

    async fn keep_alive(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let answer = keep_alive(self.slot_ctx.local().director(), request.get_ref());
        answer.await.map(Response::new)
    }

    async fn close_session(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.change(request, async |director, message| {
            close_session(director, message).await
        })
        .await
    }
}
