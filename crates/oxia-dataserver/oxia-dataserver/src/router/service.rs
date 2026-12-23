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
//! two ports, on each data slot, and that of the ctl slot, which gets the
//! calls for the whole server from the internal port.

use std::rc::Rc;

use bytes::Bytes;
use grpc_compio::server::SlotContext;
use oxia_dscp::handler::{
    add_follower, become_leader, delete_shard, freeze_shard, get_status, new_term, remove_observer,
};
use oxia_dscp::no_shard;
use oxia_dscp::slots::{Coordinator, CtlSlot, Data};
use oxia_dsdp::controller::shard_director::ShardController;
use oxia_dsdp::handler::public::{self, not_leader, ok};
use oxia_dsdp::handler::replication::{replicate, send_snapshot, truncate};
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_dsdp::slots::{DataSlot, SlotStatus};
use oxia_error::{Code, ProtocolError, Status};
use oxia_rpc::grpc_server::{Call, Requests, Service};
use oxia_rpc::grpcmetrics::{self, RpcType};
use oxia_stream::method::{self, Kind, Lookup, Method, Port};
use oxia_stream::stream::{self, Open, ShardEnd};
use roble::Fs;

use super::{Route, make_refusal, route_internal, route_public};

#[cfg(test)]
#[path = "../test/router/service/mod.rs"]
mod tests;

/// The service of the public port on a data slot.
pub(crate) struct PublicService<F: Fs + 'static, R: ReplicationRpc + 'static> {
    slot_ctx: SlotContext<Data<F, R>>,
    /// Whether a call must be sent to an authority that the assignments
    /// allow, as Go's option `validateAuthority`.
    validate_authority: bool,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> PublicService<F, R> {
    /// The service of the calls that its slot runs.
    pub(crate) fn new(slot_ctx: SlotContext<Data<F, R>>, validate_authority: bool) -> Self {
        register_metrics(Port::Public);
        PublicService {
            slot_ctx,
            validate_authority,
        }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Service for PublicService<F, R> {
    fn rpc_type(&self, method: &str) -> Option<RpcType> {
        find_rpc_type(Port::Public, method)
    }

    async fn call(&self, mut call: Call) -> Status {
        let slot = self.slot_ctx.local();
        let assignments = &**slot.assignments();
        let found = async {
            let method = method::find(Port::Public, call.method())?;
            let message = read_request_message(method, &mut call.requests).await?;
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
                pass_to_shard(&self.slot_ctx, method, &target, message, call, missing).await
            }
            Ok((method, None, message)) => {
                let message = message.unwrap_or_default();
                let served = no_shard::serve_public(method, &message, assignments, call);
                into_status(served.await)
            }
            Err(status) => status,
        }
    }
}

/// The service of the internal port on a data slot.
pub(crate) struct InternalService<F: Fs + 'static, R: ReplicationRpc + 'static> {
    slot_ctx: SlotContext<Data<F, R>>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> InternalService<F, R> {
    /// The service of the calls that its slot runs.
    pub(crate) fn new(slot_ctx: SlotContext<Data<F, R>>) -> Self {
        register_metrics(Port::Internal);
        InternalService { slot_ctx }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Service for InternalService<F, R> {
    fn rpc_type(&self, method: &str) -> Option<RpcType> {
        find_rpc_type(Port::Internal, method)
    }

    async fn call(&self, mut call: Call) -> Status {
        let slot = self.slot_ctx.local();
        let found = async {
            let method = method::find(Port::Internal, call.method())?;
            let message = read_request_message(method, &mut call.requests).await?;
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
                pass_to_shard(&self.slot_ctx, method, &target, message, call, missing).await
            }
            // The router sends those of the coordinator to the ctl slot,
            // until the server closes
            Ok((method, None, _)) if method.service != method::HEALTH_SERVICE => {
                ProtocolError::ResourceUnavailable.into()
            }
            Ok((method, None, message)) => {
                let message = message.unwrap_or_default();
                let assignments = slot.assignments();
                let served = oxia_dscp::health::serve(method, &message, assignments, call);
                into_status(served.await)
            }
            Err(status) => status,
        }
    }
}

/// The service of the ctl slot: the calls of the coordinator for the
/// whole server.
pub(crate) struct CtlService<F: Fs + 'static, R: ReplicationRpc + 'static> {
    slot_ctx: SlotContext<CtlSlot<F, R>>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> CtlService<F, R> {
    /// The service of the slot.
    pub(crate) fn new(slot_ctx: SlotContext<CtlSlot<F, R>>) -> Self {
        CtlService { slot_ctx }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Service for CtlService<F, R> {
    fn rpc_type(&self, method: &str) -> Option<RpcType> {
        find_rpc_type(Port::Internal, method)
    }

    async fn call(&self, mut call: Call) -> Status {
        let slot = self.slot_ctx.local();
        let served = async {
            let method = method::find(Port::Internal, call.method())?;
            let message = read_request_message(method, &mut call.requests).await?;
            let bound = slot.instance_id();
            route_internal(method, call.metadata(), message.as_deref(), bound)?;
            let message = message.unwrap_or_default();
            let server = Coordinator(&self.slot_ctx);
            no_shard::serve_internal(method, &message, slot.assignments(), &server, call).await
        };
        into_status(served.await)
    }
}

/// How the messages of `method` stream, if `port` serves it, for the metrics
/// of its calls.
fn find_rpc_type(port: Port, method: &str) -> Option<RpcType> {
    method::find(port, method)
        .ok()
        .map(|method| to_rpc_type(method.kind))
}

fn to_rpc_type(kind: Kind) -> RpcType {
    match kind {
        Kind::Unary => RpcType::Unary,
        Kind::ServerStreaming => RpcType::ServerStream,
        Kind::ClientStreaming => RpcType::ClientStream,
        Kind::BidiStreaming => RpcType::BidiStream,
    }
}

/// Makes the series of the methods of `port` on the slot, as Go's `Register`
/// does for each gRPC server.
fn register_metrics(port: Port) {
    let methods: Vec<(RpcType, String)> = method::all(port)
        .map(|method| {
            let name = format!("/{}/{}", method.service, method.name);
            (to_rpc_type(method.kind), name)
        })
        .collect();
    grpcmetrics::register(
        methods
            .iter()
            .map(|(rpc_type, name)| (*rpc_type, name.as_str())),
    );
}

/// The status that ends a call that the slot served itself.
fn into_status(served: Result<(), Status>) -> Status {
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
async fn read_request_message(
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
async fn pass_to_shard<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot_ctx: &SlotContext<Data<F, R>>,
    method: &'static Method,
    target: &Target,
    message: Option<Bytes>,
    mut call: Call,
    missing: impl FnOnce() -> Status,
) -> Status {
    let director = slot_ctx.local().director();
    let found = match director.get(target.shard) {
        // Another call deleted the shard since this one came to its slot: it
        // opens the shard again
        None if method.lookup == Lookup::Open => reopen_shard(slot_ctx, target.shard).await,
        found => found,
    };
    let Some(controller) = found else {
        // A call that opens a shard which moved to another slot tries again
        let closing = slot_ctx.local().status() == SlotStatus::Closing;
        let status = if method.lookup == Lookup::Open || closing {
            ProtocolError::ResourceUnavailable.into()
        } else {
            missing()
        };
        return make_refusal(method, message.as_deref(), status);
    };
    let head = Open {
        method,
        shard: target.shard,
        term: target.term,
        metadata: call.take_metadata(),
        deadline: call.deadline(),
    };
    stream::serve(head, message, call.requests, call.responses, |end| {
        // On a task of its own, which outlives the call: a client that goes
        // away doesn't stop a change of the shard halfway
        let handled = handle_shard_call(slot_ctx.clone(), controller, end);
        director.runtime().spawn(handled).detach();
    })
    .await
}

/// The shard `shard`, for a call that opens it, if the ctl slot gives it
/// to this slot once more.
async fn reopen_shard<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot_ctx: &SlotContext<Data<F, R>>,
    shard: i64,
) -> Option<Rc<ShardController<F, R>>> {
    let state = slot_ctx.local();
    // The service has checked that the call is of this instance
    let instance_id = state.instance_id().map(str::to_owned);
    DataSlot::find_slot(slot_ctx, shard, true, instance_id).await?;
    state.director().get(shard)
}

/// Runs the handler of `stream`, a call to the shard of `controller`.
async fn handle_shard_call<F: Fs + 'static, R: ReplicationRpc + 'static>(
    slot_ctx: SlotContext<Data<F, R>>,
    controller: Rc<ShardController<F, R>>,
    stream: ShardEnd,
) {
    let (slot_ctx, controller) = (&slot_ctx, &*controller);
    let Method { service, name, .. } = stream.head().method;
    if !service.starts_with("replication.") {
        return public::serve(controller, stream).await;
    }
    let handled = match *name {
        // They end the call themselves
        "Replicate" => return replicate(controller, stream).await,
        "SendSnapshot" => return send_snapshot(controller, stream).await,
        "Truncate" => truncate(controller, &stream).await,
        "NewTerm" => new_term(controller, &stream).await,
        "BecomeLeader" => become_leader(controller, &stream).await,
        "AddFollower" => add_follower(controller, &stream).await,
        "RemoveObserver" => remove_observer(controller, &stream).await,
        "FreezeShard" => freeze_shard(controller, &stream).await,
        "GetStatus" => get_status(controller, &stream).await,
        "DeleteShard" => delete_shard(slot_ctx, controller, &stream).await,
        name => Err(Status::new(
            Code::Unimplemented,
            format!("method {name} not implemented"),
        )),
    };
    stream.close(handled.err().unwrap_or_else(ok));
}
