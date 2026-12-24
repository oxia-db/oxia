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
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_dsdp::slots::DataSlot;
use oxia_proto::services::replication::oxia_coordination_server::OxiaCoordination;
use roble::Fs;

use super::change::change;

/// The service of the coordinator on a data slot.
#[derive(Debug)]
pub(crate) struct CoordinationService<F: Fs + 'static, R: ReplicationRpc + 'static> {
    slot_ctx: SlotContext<Data<F, R>>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> CoordinationService<F, R> {
    /// The service of the calls that the slot of `slot_ctx` runs.
    #[must_use]
    pub(crate) fn new(slot_ctx: SlotContext<Data<F, R>>) -> Self {
        CoordinationService { slot_ctx }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> OxiaCoordination for CoordinationService<F, R> {
    async fn push_shard_assignments(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<Bytes>, Status> {
        let peer = request.remote_addr();
        let pushed = handler::push_shard_assignments(&self.slot_ctx, request.into_inner(), peer);
        pushed.await.map(Response::new)
    }

    async fn new_term(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        change(&self.slot_ctx, request, handler::new_term).await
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
        change(&self.slot_ctx, request, handler::add_follower).await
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
            // Both steps, so that no client that goes away leaves a deleted shard
            // in its slot
            let leave = async |shard| DataSlot::release_shard(&slot_ctx, shard).await;
            handler::delete_shard(slot_ctx.local().director(), &message, leave).await
        });
        deleted.await.map(Response::new)
    }

    async fn handshake(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let bound = handler::handshake(&self.slot_ctx, request.get_ref(), request.remote_addr());
        bound.await.map(Response::new)
    }

    async fn get_info(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        handler::get_info(request.get_ref(), request.remote_addr()).map(Response::new)
    }

    async fn remove_observer(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        change(&self.slot_ctx, request, handler::remove_observer).await
    }

    async fn freeze_shard(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        change(&self.slot_ctx, request, handler::freeze_shard).await
    }
}
