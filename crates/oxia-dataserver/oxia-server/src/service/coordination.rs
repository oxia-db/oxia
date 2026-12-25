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
use oxia_dsapi::stream::{change, run_to_end, run_to_end_with};
use oxia_dscp::handler;
use oxia_dscp::slots::Data;
use oxia_dsdp::rpc::ReplicationRpc;
use oxia_dsdp::shard::director::ShardDirector;
use oxia_dsdp::slots::DataSlot;
use oxia_proto::services::replication::oxia_coordination_server::OxiaCoordination;
use roble::Fs;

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

    /// The answer to `request` of `handler`, which changes a shard.
    async fn change<H>(
        &self,
        request: Request<Bytes>,
        handler: H,
    ) -> Result<Response<Bytes>, Status>
    where
        H: AsyncFnOnce(&ShardDirector<F, R>, &[u8]) -> Result<Bytes, Status> + 'static,
    {
        let slot = self.slot_ctx.local();
        change(slot.runtime(), slot.director(), request, handler).await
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
        self.change(request, handler::new_term).await
    }

    async fn become_leader(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let slot = self.slot_ctx.local();
        let (director, message) = (Rc::clone(slot.director()), request.into_inner());
        let led = run_to_end_with(slot.runtime(), |client_gone| async move {
            handler::become_leader(&director, &message, client_gone).await
        });
        led.await.map(Response::new)
    }

    async fn add_follower(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.change(request, handler::add_follower).await
    }

    async fn get_status(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let director = self.slot_ctx.local().director();
        let status = handler::get_status(director, request.get_ref());
        status.await.map(Response::new)
    }

    async fn delete_shard(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let (slot_ctx, message) = (self.slot_ctx.clone(), request.into_inner());
        let deleted = run_to_end(self.slot_ctx.local().runtime(), async move {
            // Both steps, so that no client that goes away leaves a deleted shard
            // in its slot
            let leave = async |shard| DataSlot::release_shard(&slot_ctx, shard).await;
            handler::delete_shard(slot_ctx.local().director(), &message, leave).await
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
        self.change(request, handler::remove_observer).await
    }

    async fn freeze_shard(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        self.change(request, handler::freeze_shard).await
    }
}
