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
//! The calls that a data server serves on the slot of their shard
//! The services of the servers of a data server, as Go's `publicRpcServer`
//! and `internalRpcServer` are
//! ([routing](../../../../../docs/rust/3-routing.md) §2, §6, §7): those of the
//! two ports, on each data slot, and that of the control slot, which gets the
//! calls for the whole server from the internal port.

use std::fmt;
use std::rc::Rc;

use bytes::Bytes;
use grpc_compio::server::SlotContext;
use oxia_dscp::no_shard;
use oxia_dsdp::public_rpc_server::not_leader;
use oxia_error::{Code, ProtocolError, Status};
use oxia_rpc::grpc_server::{Call, Requests, Service};
use oxia_rpc::grpcmetrics::{self, RpcType};
use oxia_stream::method::{self, Kind, Lookup, Method, Port};
use oxia_stream::stream::{self, Open};
use roble::Fs;

use super::{Route, refusal, route_internal, route_public};
use crate::slots::{Control, CpSlot, DpSlot, Shard};

#[cfg(test)]
#[path = "../test/router/service/mod.rs"]
mod tests;

/// The service of the public port on a data slot.
pub(crate) struct PublicService<S: Shard, F: Fs + 'static> {
    slot: SlotContext<DpSlot<S, F>>,
    /// Whether a call must be sent to an authority that the assignments
    /// allow, as Go's option `validateAuthority`.
    validate_authority: bool,
}

impl<S: Shard, F: Fs + 'static> PublicService<S, F> {
    /// The service of the calls that `slot` runs.
    pub(crate) fn new(slot: SlotContext<DpSlot<S, F>>, validate_authority: bool) -> Self {
        register(Port::Public);
        PublicService {
            slot,
            validate_authority,
        }
    }
}

impl<S: Shard, F: Fs + 'static> Service for PublicService<S, F> {
    fn rpc_type(&self, method: &str) -> Option<RpcType> {
        rpc_type(Port::Public, method)
    }

    async fn call(&self, mut call: Call) -> Status {
        let slot = self.slot.local();
        let assignments = &**slot.assignments();
        let found = async {
            let method = method::find(Port::Public, call.method())?;
            let message = request_message(method, &mut call.requests).await?;
            let route = route_public(
                method,
                call.metadata(),
                message.as_deref(),
                call.authority(),
                assignments,
                self.validate_authority,
            )?;
            Ok::<_, Status>((method, Target::of(route), message))
        };
        match found.await {
            Ok((method, Some(target), message)) => {
                let missing = || not_leader(target.shard, Some(assignments));
                pass(&self.slot, method, &target, message, call, missing).await
            }
            Ok((method, None, message)) => {
                let message = message.unwrap_or_default();
                let served = no_shard::serve_public(method, &message, assignments, call);
                status_of(served.await)
            }
            Err(status) => status,
        }
    }
}

/// The service of the internal port on a data slot.
pub(crate) struct InternalService<S: Shard, F: Fs + 'static> {
    slot: SlotContext<DpSlot<S, F>>,
}

impl<S: Shard, F: Fs + 'static> InternalService<S, F> {
    /// The service of the calls that `slot` runs.
    pub(crate) fn new(slot: SlotContext<DpSlot<S, F>>) -> Self {
        register(Port::Internal);
        InternalService { slot }
    }
}

impl<S: Shard, F: Fs + 'static> Service for InternalService<S, F> {
    fn rpc_type(&self, method: &str) -> Option<RpcType> {
        rpc_type(Port::Internal, method)
    }

    async fn call(&self, mut call: Call) -> Status {
        let slot = self.slot.local();
        let found = async {
            let method = method::find(Port::Internal, call.method())?;
            let message = request_message(method, &mut call.requests).await?;
            let route = route_internal(
                method,
                call.metadata(),
                message.as_deref(),
                slot.instance_id(),
            )?;
            Ok::<_, Status>((method, Target::of(route), message))
        };
        match found.await {
            Ok((method, Some(target), message)) => {
                let missing = || match method.lookup {
                    Lookup::Member => ProtocolError::NodeIsNotMember.into(),
                    Lookup::None | Lookup::Leader | Lookup::Open => {
                        ProtocolError::NodeIsNotLeader.into()
                    }
                };
                pass(&self.slot, method, &target, message, call, missing).await
            }
            // The router sends those of the coordinator to the control slot,
            // until the server closes
            Ok((method, None, _)) if method.service != method::HEALTH_SERVICE => {
                ProtocolError::ResourceUnavailable.into()
            }
            Ok((method, None, message)) => {
                let message = message.unwrap_or_default();
                let assignments = slot.assignments();
                let served = oxia_dscp::health::serve(method, &message, assignments, call);
                status_of(served.await)
            }
            Err(status) => status,
        }
    }
}

/// The service of the control slot: the calls of the coordinator for the
/// whole server.
pub(crate) struct ControlService<S: Shard, F: Fs + 'static> {
    slot: SlotContext<CpSlot<S, F>>,
}

impl<S: Shard, F: Fs + 'static> ControlService<S, F> {
    /// The service of `slot`.
    pub(crate) fn new(slot: SlotContext<CpSlot<S, F>>) -> Self {
        ControlService { slot }
    }
}

impl<S: Shard, F: Fs + 'static> Service for ControlService<S, F> {
    fn rpc_type(&self, method: &str) -> Option<RpcType> {
        rpc_type(Port::Internal, method)
    }

    async fn call(&self, mut call: Call) -> Status {
        let slot = self.slot.local();
        let served = async {
            let method = method::find(Port::Internal, call.method())?;
            let message = request_message(method, &mut call.requests).await?;
            let bound = slot.instance_id();
            route_internal(
                method,
                call.metadata(),
                message.as_deref(),
                bound.as_deref(),
            )?;
            let message = message.unwrap_or_default();
            let server = Control(&self.slot);
            no_shard::serve_internal(method, &message, slot.assignments(), &server, call).await
        };
        status_of(served.await)
    }
}

/// How the messages of `method` stream, if `port` serves it, for the metrics
/// of its calls.
fn rpc_type(port: Port, method: &str) -> Option<RpcType> {
    method::find(port, method)
        .ok()
        .map(|method| rpc_type_of(method.kind))
}

fn rpc_type_of(kind: Kind) -> RpcType {
    match kind {
        Kind::Unary => RpcType::Unary,
        Kind::ServerStreaming => RpcType::ServerStream,
        Kind::ClientStreaming => RpcType::ClientStream,
        Kind::BidiStreaming => RpcType::BidiStream,
    }
}

/// Makes the series of the methods of `port` on the slot, as Go's `Register`
/// does for each gRPC server.
fn register(port: Port) {
    let methods: Vec<(RpcType, String)> = method::all(port)
        .map(|method| {
            let name = format!("/{}/{}", method.service, method.name);
            (rpc_type_of(method.kind), name)
        })
        .collect();
    grpcmetrics::register(
        methods
            .iter()
            .map(|(rpc_type, name)| (*rpc_type, name.as_str())),
    );
}

/// The status that ends a call that the slot served itself.
fn status_of(served: Result<(), Status>) -> Status {
    match served {
        Ok(()) => Status::new(Code::Ok, ""),
        Err(status) => status,
    }
}

/// What a call is for.
struct Target {
    shard: i64,
    /// The term of a replication stream, from its headers.
    term: Option<i64>,
}

impl Target {
    /// What the call that goes as `route` says is for: a shard, or none.
    fn of(route: Route<'_>) -> Option<Self> {
        match route {
            Route::Shard { shard, term, .. } => Some(Target { shard, term }),
            Route::NoShard => None,
        }
    }
}

/// The message of the request of a call to `method`, if the method takes one
/// message, as grpc-go reads it before the handler.
async fn request_message(
    method: &Method,
    requests: &mut Requests,
) -> Result<Option<Bytes>, Status> {
    if method.kind.client_streaming() {
        return Ok(None);
    }
    requests.single().await.map(Some)
}

/// Passes `call`, whose request is `message` if its method takes one, to its
/// shard, until the shard ends it, with the status that it returns. grpc-compio
/// took the call to the slot of the shard: if the shard isn't here, no slot
/// has it, and the status is Go's, `missing`, or nothing can say, as the
/// server closes.
async fn pass<S: Shard, F: Fs + 'static>(
    slot: &SlotContext<DpSlot<S, F>>,
    method: &'static Method,
    target: &Target,
    message: Option<Bytes>,
    mut call: Call,
    missing: impl FnOnce() -> Status,
) -> Status {
    let state = slot.local();
    let found = match state.shards().get(target.shard) {
        // Another call deleted the shard since this one came to its slot: it
        // opens the shard again
        None if method.lookup == Lookup::Open => reopen(slot, target.shard).await,
        found => found,
    };
    let Some(shard) = found else {
        // One that moved to another slot has the caller try again
        let status = if method.lookup == Lookup::Open || state.is_unavailable() {
            ProtocolError::ResourceUnavailable.into()
        } else {
            missing()
        };
        return refusal(method, message.as_deref(), status);
    };
    let head = Open {
        method,
        shard: target.shard,
        term: target.term,
        metadata: call.take_metadata(),
        deadline: call.deadline(),
    };
    stream::serve(head, message, call.requests, call.responses, |end| {
        state.runtime().watch(|| Rc::clone(&shard).open(end));
    })
    .await
}

/// The shard `shard`, for a call that opens it, if the control slot gives it
/// to `slot` once more.
async fn reopen<S: Shard, F: Fs + 'static>(
    slot: &SlotContext<DpSlot<S, F>>,
    shard: i64,
) -> Option<Rc<S>> {
    let state = slot.local();
    // The service has checked that the call is of this instance
    let instance_id = state.instance_id().map(str::to_owned);
    let found = state.find(slot.id(), shard, true, instance_id).await?;
    if found != slot.id() {
        return None;
    }
    state.shards().get(shard)
}

impl<S: Shard, F: Fs + 'static> fmt::Debug for PublicService<S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PublicService").finish_non_exhaustive()
    }
}
