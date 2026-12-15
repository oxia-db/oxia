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

//! The router of each port of a data server, as the transport's service, as
//! Go's `publicRpcServer` and `internalRpcServer` are
//! ([routing](../../../../../docs/rust/3-routing.md) §2, §7): it finds the
//! shard of a call, in Go's order, and passes the call to it as a stream,
//! whose frames it relays until the shard ends the call.
//!
//! Not served yet: the calls for no shard (§9), which are refused with
//! `Unimplemented` once their checks pass. `GetShardAssignments` comes with
//! its stream of the assignments, and `PushShardAssignments`, `Handshake` and
//! `GetInfo`, with the control thread.

use std::convert::Infallible;
use std::future::{pending, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use bytes::Bytes;
use oxia_common::constant::{LeaderHint, ProtocolError};
use oxia_common::rpc::grpc::{Code, Status};
use oxia_common::rpc::grpc_server::{Call, Requests, Responses, Service};

use super::method::{self, Lookup, Method, Port};
use super::shards::{Shard, Shards};
use super::stream::{CallerEnd, Open, Streams, ToCaller, credit_of};
use super::{Route, refusal, route_internal, route_public};
use crate::assignment::ShardAssignmentsDispatcher;

#[cfg(test)]
mod tests;

/// The router of the public port, as Go's `publicRpcServer`.
#[derive(Debug)]
pub struct PublicRouter<S> {
    shards: Rc<Shards<S>>,
    streams: Rc<Streams>,
    assignments: Rc<ShardAssignmentsDispatcher>,
    /// Whether a call must be sent to an authority that the assignments
    /// allow, as Go's option `validateAuthority`.
    validate_authority: bool,
}

impl<S> PublicRouter<S> {
    /// The router of the calls to `shards`, the shards that the core runs,
    /// which passes them as `streams`, those of the core, with the core's
    /// copy of the `assignments`.
    pub fn new(
        shards: Rc<Shards<S>>,
        streams: Rc<Streams>,
        assignments: Rc<ShardAssignmentsDispatcher>,
        validate_authority: bool,
    ) -> Self {
        PublicRouter {
            shards,
            streams,
            assignments,
            validate_authority,
        }
    }
}

impl<S: Shard> Service for PublicRouter<S> {
    async fn call<'a>(&'a self, mut call: Call<'a>) -> Status {
        let found = async {
            let method = method::find(Port::Public, call.method())?;
            let message = request_message(method, &mut call.requests).await?;
            let route = route_public(
                method,
                call.metadata(),
                message.as_deref(),
                call.authority(),
                &self.assignments,
                self.validate_authority,
            )?;
            let found = find_shard(&self.shards, method, route, Some(&self.assignments));
            let target = found.map_err(|status| refusal(method, message.as_deref(), status))?;
            Ok::<_, Status>((method, message, target))
        };
        match found.await {
            Ok((method, message, target)) => {
                pass(&self.streams, target, method, message, call).await
            }
            Err(status) => status,
        }
    }
}

/// The router of the internal port, as Go's `internalRpcServer`.
#[derive(Debug)]
pub struct InternalRouter<S> {
    shards: Rc<Shards<S>>,
    streams: Rc<Streams>,
    /// The id of the instance that the server is bound to, as its `MANIFEST`
    /// has it, if it is bound.
    instance_id: Option<String>,
}

impl<S> InternalRouter<S> {
    /// The router of the calls to `shards`, the shards that the core runs,
    /// which passes them as `streams`, those of the core, in a server bound
    /// to `instance_id`, if it is.
    pub fn new(shards: Rc<Shards<S>>, streams: Rc<Streams>, instance_id: Option<String>) -> Self {
        InternalRouter {
            shards,
            streams,
            instance_id,
        }
    }
}

impl<S: Shard> Service for InternalRouter<S> {
    async fn call<'a>(&'a self, mut call: Call<'a>) -> Status {
        let found = async {
            let method = method::find(Port::Internal, call.method())?;
            let message = request_message(method, &mut call.requests).await?;
            let route = route_internal(
                method,
                call.metadata(),
                message.as_deref(),
                self.instance_id.as_deref(),
            )?;
            let found = find_shard(&self.shards, method, route, None);
            let target = found.map_err(|status| refusal(method, message.as_deref(), status))?;
            Ok::<_, Status>((method, message, target))
        };
        match found.await {
            Ok((method, message, target)) => {
                pass(&self.streams, target, method, message, call).await
            }
            Err(status) => status,
        }
    }
}

/// The shard that a call goes to, as Go's handler finds it in its shards
/// director.
struct Target<S> {
    shard: Rc<S>,
    /// The id of the shard.
    id: i64,
    /// The term of a replication stream, from its headers.
    term: Option<i64>,
}

/// The message of the request of a call to `method`, if the method takes one
/// message: the router reads it to find the shard, as grpc-go reads it before
/// the handler.
async fn request_message(
    method: &Method,
    requests: &mut Requests<'_>,
) -> Result<Option<Bytes>, Status> {
    if method.kind.client_streaming() {
        return Ok(None);
    }
    requests.single().await.map(Some)
}

/// The shard of a call to `method` that `route` sends to a shard, as Go's
/// handler finds it in its shards director: opened if the core doesn't run
/// it and the method opens it, else the status that Go answers then, with
/// the leader that the `assignments` name on the public port. Go has decoded
/// the request message before, which the caller checks when it refuses.
fn find_shard<S>(
    shards: &Shards<S>,
    method: &Method,
    route: Route<'_>,
    assignments: Option<&ShardAssignmentsDispatcher>,
) -> Result<Target<S>, Status> {
    let Route::Shard {
        shard: id, term, ..
    } = route
    else {
        return Err(Status::new(
            Code::Unimplemented,
            format!("{}/{} is not served yet", method.service, method.name),
        ));
    };
    let shard = match method.lookup {
        Lookup::Open => Ok(shards.get_or_open(id)),
        Lookup::Member => shards
            .get(id)
            .ok_or_else(|| ProtocolError::NodeIsNotMember.into()),
        // `None` is a method for no shard, which `route` sends to none
        Lookup::Leader | Lookup::None => shards.get(id).ok_or_else(|| not_leader(id, assignments)),
    }?;
    Ok(Target { shard, id, term })
}

/// `ErrNodeIsNotLeader`, for `shard`, with the leader that the `assignments`
/// name, if any, as Go's `resolveLeader` gives it on the public port.
fn not_leader(shard: i64, assignments: Option<&ShardAssignmentsDispatcher>) -> Status {
    let Some(assignments) = assignments else {
        return ProtocolError::NodeIsNotLeader.into();
    };
    let leader = assignments.leader(shard).unwrap_or_default();
    let leader = String::from_utf8_lossy(&leader);
    let hint = LeaderHint {
        shard,
        leader: &leader,
    };
    ProtocolError::NodeIsNotLeader.status(ProtocolError::NodeIsNotLeader.to_string(), Some(hint))
}

/// Passes `call` to `method` to the shard of `target` as one of the core's
/// `streams`, with the request `message` if the method takes one, and relays
/// its frames until the shard ends the call: with the status that it returns.
async fn pass<S: Shard>(
    streams: &Rc<Streams>,
    target: Target<S>,
    method: &'static Method,
    message: Option<Bytes>,
    mut call: Call<'_>,
) -> Status {
    let head = Open {
        method,
        shard: target.id,
        term: target.term,
        metadata: call.take_metadata(),
        deadline: call.deadline(),
    };
    let client_streaming = message.is_none();
    let (caller, end) = streams.open_here(head, message);
    target.shard.open(end);
    let mut responses = pin!(relay_responses(&caller, &mut call.responses));
    if !client_streaming {
        return responses.await;
    }
    let mut requests = pin!(relay_requests(&caller, &mut call.requests));
    poll_fn(|cx| {
        if let Poll::Ready(status) = responses.as_mut().poll(cx) {
            return Poll::Ready(status);
        }
        requests.as_mut().poll(cx).map(|Err(status)| status)
    })
    .await
}

/// Passes the request messages of a call to its shard, as the shard grants
/// credit for them, and then the end of the request. Returns only the status
/// of a read that failed.
async fn relay_requests(
    caller: &CallerEnd,
    requests: &mut Requests<'_>,
) -> Result<Infallible, Status> {
    loop {
        caller.credit().await;
        match requests.next().await? {
            Some(message) => caller.send(message),
            None => {
                caller.half_close();
                return pending().await;
            }
        }
    }
}

/// Sends the response messages of the shard of a call to its client, and
/// grants the shard the credit of each back as it goes, until the shard ends
/// the call: returns its status, or that of a send that failed.
async fn relay_responses(caller: &CallerEnd, responses: &mut Responses<'_>) -> Status {
    loop {
        match caller.next().await {
            ToCaller::Message(message) => {
                let credit = credit_of(&message);
                if let Err(status) = responses.send(message).await {
                    return status;
                }
                caller.grant(credit);
            }
            ToCaller::Close(status) => return status,
        }
    }
}
