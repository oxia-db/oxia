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

//! The calls that change a shard.

use std::rc::Rc;

use bytes::Bytes;
use grpc_compio::server::SlotContext;
use grpc_compio::{Request, Response, Status};
use oxia_dsapi::stream::run_to_end;
use oxia_dscp::slots::Data;
use oxia_dsdp::controller::shard_director::ShardDirector;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use roble::Fs;

/// The answer of `handler` to `request`. The handler runs to its end, even once
/// the client is gone: a change doesn't stop halfway.
pub(super) async fn change<F, R, H>(
    slot_ctx: &SlotContext<Data<F, R>>,
    request: Request<Bytes>,
    handler: H,
) -> Result<Response<Bytes>, Status>
where
    F: Fs + 'static,
    R: ReplicationRpc + 'static,
    H: AsyncFnOnce(&ShardDirector<F, R>, &[u8]) -> Result<Bytes, Status> + 'static,
{
    let director = Rc::clone(slot_ctx.local().director());
    let runtime = director.runtime().clone();
    let message = request.into_inner();
    let changed = run_to_end(&runtime, async move { handler(&director, &message).await });
    changed.await.map(Response::new)
}
