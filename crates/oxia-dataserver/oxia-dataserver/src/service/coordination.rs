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

//! `OxiaCoordination`, the service of the coordinator, on the internal port.

use std::rc::Rc;

use bytes::Bytes;
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use grpc_compio::{Request, Response, Status};
use oxia_dsapi::stream::{run_to_end, run_to_end_with};
use oxia_dscp::handler;
use oxia_dscp::slots::Data;
use oxia_dsdp::controller::shard_director::ShardDirector;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_proto::services::replication::oxia_coordination_server::OxiaCoordination;
use roble::Fs;

/// The service of the coordinator on a data slot.
#[derive(Debug)]
pub(crate) struct CoordinationService<F: Fs + 'static, R: ReplicationRpc + 'static> {
    slot_ctx: SlotContext<Data<F, R>>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> CoordinationService<F, R> {
    /// The service of the calls that the slot of `slot_ctx` runs.
    pub(crate) fn new(slot_ctx: SlotContext<Data<F, R>>) -> Self {
        CoordinationService { slot_ctx }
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
        let director = Rc::clone(self.slot_ctx.local().director());
        let runtime = director.runtime().clone();
        let message = request.into_inner();
        let changed = run_to_end(&runtime, async move { handler(&director, &message).await });
        changed.await.map(Response::new)
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> OxiaCoordination for CoordinationService<F, R> {
    async fn push_shard_assignments(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<Bytes>, Status> {
        let pushed = handler::push_shard_assignments(&self.slot_ctx, request.into_inner());
        pushed.await.map(Response::new)
    }

    async fn new_term(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.change(request, async |director, message| {
            handler::new_term(director, message).await
        })
        .await
    }

    async fn become_leader(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let director = Rc::clone(self.slot_ctx.local().director());
        let runtime = director.runtime().clone();
        let message = request.into_inner();
        let led = run_to_end_with(&runtime, |client_gone| async move {
            handler::become_leader(&director, &message, client_gone).await
        });
        led.await.map(Response::new)
    }

    async fn add_follower(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.change(request, async |director, message| {
            handler::add_follower(director, message).await
        })
        .await
    }

    async fn get_status(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let director = self.slot_ctx.local().director();
        let status = handler::get_status(director, request.get_ref());
        status.await.map(Response::new)
    }

    async fn delete_shard(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let slot_ctx = self.slot_ctx.clone();
        let runtime = slot_ctx.local().director().runtime().clone();
        let message = request.into_inner();
        let deleted = run_to_end(&runtime, async move {
            handler::delete_shard(&slot_ctx, &message).await
        });
        deleted.await.map(Response::new)
    }

    async fn handshake(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let bound = handler::handshake(&self.slot_ctx, request.get_ref());
        bound.await.map(Response::new)
    }

    async fn get_info(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        handler::get_info(request.get_ref()).map(Response::new)
    }

    async fn remove_observer(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.change(request, async |director, message| {
            handler::remove_observer(director, message).await
        })
        .await
    }

    async fn freeze_shard(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.change(request, async |director, message| {
            handler::freeze_shard(director, message).await
        })
        .await
    }
}
