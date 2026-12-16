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
//! ([routing](../../../../../docs/rust/3-routing.md) §2, §6, §7): it finds
//! the shard of a call, in Go's order, and the core that runs it, and passes
//! the call to it as a stream, whose frames it relays until the shard ends
//! the call. [`serve_inbox`] is the other side of it, on the core of the
//! shard.
//!
//! Not served yet: the calls for no shard (§9), which are refused with
//! `Unimplemented` once their checks pass. `GetShardAssignments` comes with
//! its stream of the assignments, and `PushShardAssignments`, `Handshake` and
//! `GetInfo`, with the control thread.

use std::convert::Infallible;
use std::future::{pending, poll_fn};
use std::ops::ControlFlow;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use bytes::Bytes;
use oxia_common::constant::{LeaderHint, ProtocolError};
use oxia_common::rpc::grpc::{Code, Status};
use oxia_common::rpc::grpc_server::{Call, Requests, Responses, Service};

use super::inbox::{Inbox, ToCore};
use super::method::{self, Lookup, Method, Port};
use super::shards::{Place, Shard, Shards};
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
    /// The router of the calls to `shards`, the shards of the server as the
    /// core knows them, which passes them as `streams`, those of the core,
    /// with the core's copy of the `assignments`.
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
            let target = target(method, message.as_deref(), route)?;
            Ok::<_, Status>((head(method, target, &mut call), message))
        };
        match found.await {
            Ok((head, message)) => {
                let assignments = Some(&*self.assignments);
                pass(
                    &self.shards,
                    &self.streams,
                    assignments,
                    head,
                    message,
                    call,
                )
                .await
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
    /// The router of the calls to `shards`, the shards of the server as the
    /// core knows them, which passes them as `streams`, those of the core, in
    /// a server bound to `instance_id`, if it is.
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
            let target = target(method, message.as_deref(), route)?;
            Ok::<_, Status>((head(method, target, &mut call), message))
        };
        match found.await {
            Ok((head, message)) => {
                pass(&self.shards, &self.streams, None, head, message, call).await
            }
            Err(status) => status,
        }
    }
}

/// Serves the `inbox` of a core: it opens the calls that the routers of the
/// other cores pass to the `shards` that the core runs, gives the frames of
/// the core's `streams` to them, and takes what the control thread tells the
/// core of the shards. It doesn't end by itself, as the `streams` have a
/// sender to the inbox too.
pub fn serve_inbox<S: Shard>(
    inbox: Inbox<ToCore>,
    shards: Rc<Shards<S>>,
    streams: Rc<Streams>,
) -> impl Future<Output = ()> {
    let take = move |letter| match letter {
        ToCore::Stream(letter) => {
            if let Some((shard, end)) = streams.take(letter, |shard| shards.running(shard)) {
                shard.open(end);
            }
        }
        ToCore::Shards(update) => shards.take(update),
    };
    inbox.run(take)
}

/// What a call is for.
struct Target {
    shard: i64,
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

/// What a call to `method` is for, as `route` says: a shard. The calls for
/// none aren't served yet, and are refused once the request `message`
/// decodes.
fn target(method: &Method, message: Option<&[u8]>, route: Route<'_>) -> Result<Target, Status> {
    match route {
        Route::Shard { shard, term, .. } => Ok(Target { shard, term }),
        Route::NoShard => {
            let name = format!("{}/{}", method.service, method.name);
            let status = Status::new(Code::Unimplemented, format!("{name} is not served yet"));
            Err(refusal(method, message, status))
        }
    }
}

/// The head of the stream of `call` to `method`, with the call's headers.
fn head(method: &'static Method, target: Target, call: &mut Call<'_>) -> Open {
    Open {
        method,
        shard: target.shard,
        term: target.term,
        metadata: call.take_metadata(),
        deadline: call.deadline(),
    }
}

/// Passes `call`, whose stream has `head`, and the request `message` if its
/// method takes one, to the core that runs its shard, as one of the core's
/// `streams`, and relays its frames until the shard ends the call: with the
/// status that it returns.
///
/// The core that `shards` has for it is a hint, which costs nothing: if it
/// has none, or that core sends the call back, the control thread says which
/// one runs the shard, or that none does. Then the status is Go's, with the
/// leader that the `assignments` name on the public port.
async fn pass<S: Shard>(
    shards: &Shards<S>,
    streams: &Rc<Streams>,
    assignments: Option<&ShardAssignmentsDispatcher>,
    mut head: Open,
    mut message: Option<Bytes>,
    mut call: Call<'_>,
) -> Status {
    let mut hint = shards.get(head.shard);
    loop {
        let place = match hint.take() {
            Some(place) => place,
            None => match ask(shards, assignments, &head).await {
                Ok(place) => place,
                Err(status) => return refusal(head.method, message.as_deref(), status),
            },
        };
        let client_streaming = message.is_none();
        let caller = match place {
            Place::Here(shard) => {
                let (caller, end) = streams.open_here(head, message);
                shard.open(end);
                caller
            }
            Place::There(core) => streams.open_on(core, head, message),
        };
        match relay(&caller, client_streaming, &mut call).await {
            ControlFlow::Break(status) => return status,
            ControlFlow::Continue(sent_back) => (head, message) = *sent_back,
        }
    }
}

/// Asks the control thread for the place of the shard of the call of `head`.
/// A call that opens its shard has one. Another one gets the status that Go
/// answers for a shard that isn't in its shards director, with the leader
/// that the `assignments` name on the public port.
async fn ask<S>(
    shards: &Shards<S>,
    assignments: Option<&ShardAssignmentsDispatcher>,
    head: &Open,
) -> Result<Place<S>, Status> {
    let lookup = head.method.lookup;
    let place = shards.ask(head.shard, lookup == Lookup::Open).await?;
    place.ok_or_else(|| match lookup {
        Lookup::Member => ProtocolError::NodeIsNotMember.into(),
        _ => not_leader(head.shard, assignments),
    })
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

/// How a stream ends for its router: the call ends too, with a status, or it
/// came back ([`ToCaller::NotHere`]), and goes on to another core.
type Relayed = ControlFlow<Status, Box<(Open, Option<Bytes>)>>;

/// Relays the frames of `call` between its client and its shard, until the
/// stream ends. The requests of a `client_streaming` method come while the
/// responses go.
async fn relay(caller: &CallerEnd, client_streaming: bool, call: &mut Call<'_>) -> Relayed {
    let mut responses = pin!(relay_responses(caller, &mut call.responses));
    if !client_streaming {
        return responses.await;
    }
    let mut requests = pin!(relay_requests(caller, &mut call.requests));
    poll_fn(|cx| {
        if let Poll::Ready(relayed) = responses.as_mut().poll(cx) {
            return Poll::Ready(relayed);
        }
        let failed = requests.as_mut().poll(cx);
        failed.map(|Err(status)| ControlFlow::Break(status))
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
/// grants the shard the credit of each back as it goes, until the stream
/// ends, or a send fails, whose status ends the call.
async fn relay_responses(caller: &CallerEnd, responses: &mut Responses<'_>) -> Relayed {
    loop {
        match caller.next().await {
            ToCaller::Message(message) => {
                let credit = credit_of(&message);
                if let Err(status) = responses.send(message).await {
                    return ControlFlow::Break(status);
                }
                caller.grant(credit);
            }
            ToCaller::Close(status) => return ControlFlow::Break(status),
            ToCaller::NotHere(call) => return ControlFlow::Continue(call),
        }
    }
}
