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

//! `OxiaClient` on a data slot: the calls, whose requests come decoded, each to its handler.

use std::rc::Rc;

use buffa::view::OwnedView;
use bytes::Bytes;
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use grpc_compio::{Request, Response, Status};
use http::HeaderMap;
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequest, CreateSessionRequest, GetSequenceUpdatesRequest, ListRequest,
    NotificationsRequest, RangeScanRequest, ReadRequest, SessionHeartbeat, ShardAssignmentsRequest,
    WriteRequest,
};
use oxia_proto::services::RequestView;
use oxia_proto::services::v1::oxia_client_server::OxiaClient;
use oxia_rpc::headers::{METADATA_NAMESPACE, METADATA_SHARD_ID, read_header, read_header_int64};
use oxia_rt::Runtime;
use oxia_shard_old::ShardDirector;

use super::handlers::{Handlers, get_shard_assignments};
use crate::route::refuse_authority;
use crate::service::stream::{ReplyStream, TaskReplies, stream_apart, stream_replies};
use crate::slot::DataSlot;

/// The writes of a stream that wait for the shard, besides those that it has appended.
const WRITES_AHEAD: usize = 64;

/// The service of the clients on a data slot.
#[derive(Debug)]
pub(crate) struct ClientService<D: ShardDirector + 'static> {
    /// Runs the handlers of the write streams.
    pub(super) runtime: Runtime,
    pub(super) handlers: Rc<Handlers<D>>,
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
    fn stream<V, H>(&self, request: Request<OwnedView<V>>, handler: H) -> Response<ReplyStream>
    where
        V: 'static,
        H: AsyncFnOnce(&Handlers<D>, &OwnedView<V>, &TaskReplies) -> Result<(), Status> + 'static,
    {
        let (handlers, request) = (Rc::clone(&self.handlers), request.into_inner());
        Response::new(stream_replies(|replies| async move {
            handler(&handlers, &request, &replies).await
        }))
    }
}

impl<D: ShardDirector + 'static> OxiaClient for ClientService<D> {
    type GetShardAssignmentsStream = ReplyStream;

    async fn get_shard_assignments(
        &self,
        request: Request<RequestView<ShardAssignmentsRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        let assignments = Rc::clone(&self.handlers.assignments);
        Ok(Response::new(stream_replies(|replies| async move {
            get_shard_assignments(&assignments, &request, &replies).await
        })))
    }

    async fn write(&self, request: Request<WriteRequest>) -> Result<Response<Bytes>, Status> {
        refuse_authority(&request, request.get_ref().shard)?;
        let written = self.handlers.write(request.into_inner()).await;
        written.map(Response::new)
    }

    type WriteStreamStream = ReplyStream;

    async fn write_stream(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        let shard = write_stream_shard(request.metadata().as_ref())?;
        refuse_authority(&request, Some(shard))?;
        let (handlers, writes) = (Rc::clone(&self.handlers), request.into_inner());
        Ok(Response::new(stream_apart(
            &self.runtime,
            writes,
            WRITES_AHEAD,
            |requests, replies| async move { handlers.write_stream(shard, requests, replies).await },
        )))
    }

    type ReadStream = ReplyStream;

    async fn read(
        &self,
        request: Request<RequestView<ReadRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        refuse_authority(&request, request.get_ref().reborrow().shard)?;
        Ok(self.stream(request, Handlers::read))
    }

    type ListStream = ReplyStream;

    async fn list(
        &self,
        request: Request<RequestView<ListRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        refuse_authority(&request, request.get_ref().reborrow().shard)?;
        Ok(self.stream(request, Handlers::list))
    }

    type RangeScanStream = ReplyStream;

    async fn range_scan(
        &self,
        request: Request<RequestView<RangeScanRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        refuse_authority(&request, request.get_ref().reborrow().shard)?;
        Ok(self.stream(request, Handlers::range_scan))
    }

    type GetSequenceUpdatesStream = ReplyStream;

    async fn get_sequence_updates(
        &self,
        request: Request<RequestView<GetSequenceUpdatesRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        Ok(self.stream(request, Handlers::get_sequence_updates))
    }

    type GetNotificationsStream = ReplyStream;

    async fn get_notifications(
        &self,
        request: Request<RequestView<NotificationsRequest>>,
    ) -> Result<Response<ReplyStream>, Status> {
        Ok(self.stream(request, Handlers::get_notifications))
    }

    async fn create_session(
        &self,
        request: Request<RequestView<CreateSessionRequest>>,
    ) -> Result<Response<Bytes>, Status> {
        let created = self.handlers.create_session(request.get_ref()).await;
        created.map(Response::new)
    }

    async fn keep_alive(
        &self,
        request: Request<RequestView<SessionHeartbeat>>,
    ) -> Result<Response<Bytes>, Status> {
        let kept = self.handlers.keep_alive(request.get_ref()).await;
        kept.map(Response::new)
    }

    async fn close_session(
        &self,
        request: Request<RequestView<CloseSessionRequest>>,
    ) -> Result<Response<Bytes>, Status> {
        let closed = self.handlers.close_session(request.get_ref()).await;
        closed.map(Response::new)
    }
}

/// The shard of a `WriteStream` whose call carries `headers`: its `shard-id` header. As Go,
/// which reads it for its logs, the call must also name its `namespace`.
pub(super) fn write_stream_shard(headers: &HeaderMap) -> Result<i64, Status> {
    let shard = read_header_int64(headers, METADATA_SHARD_ID)?;
    read_header(headers, METADATA_NAMESPACE)?;
    Ok(shard)
}
