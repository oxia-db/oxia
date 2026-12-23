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

//! `OxiaLogReplication`, the service of the leaders of other servers, on the
//! internal port.

use std::rc::Rc;

use bytes::Bytes;
use grpc_compio::codec::Streaming;
use grpc_compio::server::SlotContext;
use grpc_compio::{Request, Response, Status};
use oxia_dsapi::stream::{ReplyStream, run_to_end, stream_apart};
use oxia_dscp::slots::Data;
use oxia_dsdp::handler::replication;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_proto::services::replication::oxia_log_replication_server::OxiaLogReplication;
use roble::Fs;

/// The entries of a leader that wait for the log, besides the one that it
/// appends.
const ENTRIES_AHEAD: usize = 64;

/// The service of the leaders of other servers on a data slot.
#[derive(Debug)]
pub(crate) struct ReplicationService<F: Fs + 'static, R: ReplicationRpc + 'static> {
    slot_ctx: SlotContext<Data<F, R>>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ReplicationService<F, R> {
    /// The service of the calls that the slot of `slot_ctx` runs.
    pub(crate) fn new(slot_ctx: SlotContext<Data<F, R>>) -> Self {
        ReplicationService { slot_ctx }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> OxiaLogReplication for ReplicationService<F, R> {
    async fn truncate(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let director = Rc::clone(self.slot_ctx.local().director());
        let runtime = director.runtime().clone();
        let message = request.into_inner();
        let truncated = run_to_end(&runtime, async move {
            replication::truncate(&director, &message).await
        });
        truncated.await.map(Response::new)
    }

    type ReplicateStream = ReplyStream;

    async fn replicate(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<ReplyStream>, Status> {
        let director = Rc::clone(self.slot_ctx.local().director());
        let runtime = director.runtime().clone();
        let headers = request.metadata().clone().into_headers();
        let entries = request.into_inner();
        Ok(Response::new(stream_apart(
            &runtime,
            entries,
            ENTRIES_AHEAD,
            |requests, replies| async move {
                replication::replicate(&director, &headers, requests, replies).await
            },
        )))
    }

    async fn send_snapshot(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<Bytes>, Status> {
        let director = Rc::clone(self.slot_ctx.local().director());
        let runtime = director.runtime().clone();
        let headers = request.metadata().clone().into_headers();
        let chunks = request.into_inner();
        // One chunk at a time: they are large
        let installed = stream_apart(&runtime, chunks, 1, |requests, replies| async move {
            replication::send_snapshot(&director, &headers, requests, replies).await
        });
        installed.into_single().await.map(Response::new)
    }
}
