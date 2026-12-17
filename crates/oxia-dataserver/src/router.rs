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

//! The router of the calls of a data server
//! ([routing](../../../../docs/rust/3-routing.md) §3, §7): it finds the shard
//! that a call is for, and answers on the core that accepted the call what
//! the Go server answers before it looks the shard up, in the same order.
//! The routers of the two ports ([`service`]) then find the core that runs
//! the shard, in their core's copy ([`shards`]) of the table of the control
//! thread ([`table`]), and pass the call to it as a stream ([`stream`]). They
//! serve the calls for no shard themselves ([`no_shard`], [`health`]).
//!
//! The call of a method whose request is one message is routed from that
//! message, which the transport reads first, as grpc-go decodes it before the
//! handler: a message that doesn't decode is answered with `Internal`, before
//! any refusal of the router's. The call of a client-streaming method is
//! routed from its headers, before any message.

pub mod health;
pub mod inbox;
pub mod metadata;
pub mod method;
pub mod no_shard;
pub mod service;
pub mod shards;
pub mod stream;
pub mod table;

use buffa::DecodeError;
use buffa::encoding::{Tag, WireType, check_wire_type, skip_field};
use buffa::types::decode_int64;
use http::HeaderMap;
use oxia_common::constant::{METADATA_NAMESPACE, METADATA_SHARD_ID, ProtocolError};
use oxia_common::rpc::grpc::{Code, Status};
use oxia_common::rpc::{authority, instance_id};

use crate::assignment::ShardAssignmentsDispatcher;
use method::{Method, ShardIn, decode_status};

/// Where a call goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route<'a> {
    /// To the core of `shard`.
    Shard {
        /// The shard.
        shard: i64,
        /// The namespace of a stream, from its headers.
        namespace: Option<&'a [u8]>,
        /// The term of a replication stream, from its headers: -1 from a
        /// leader that predates them, which the follower doesn't check.
        term: Option<i64>,
    },
    /// To no shard (§9): `GetShardAssignments`, `PushShardAssignments`,
    /// `Handshake`, `GetInfo`, and those of the health service.
    NoShard,
}

/// Where a call to `method` of the public port goes, as the Go server's
/// handlers find it: from the `message` of its request, which the transport
/// has read, or None for a client-streaming method, and from its `metadata`.
///
/// When `validate` is on, the call must have been sent to an `authority` that
/// the `assignments` allow, as in [`validate_authority`], unless it is to the
/// health service: a probe comes to the address of the server itself, before
/// the assignments too.
pub fn route_public<'a>(
    method: &Method,
    metadata: &'a HeaderMap,
    message: Option<&[u8]>,
    authority: Option<&str>,
    assignments: &ShardAssignmentsDispatcher,
    validate: bool,
) -> Result<Route<'a>, Status> {
    let refuse = |status| refusal(method, message, status);
    let route = match method.shard {
        ShardIn::None => Route::NoShard,
        ShardIn::Field { number, optional } => {
            let shard = match shard_field(message.unwrap_or_default(), number) {
                Ok(Some(shard)) => shard,
                Ok(None) if optional => {
                    return Err(refuse(Status::new(
                        Code::InvalidArgument,
                        "shard id is required",
                    )));
                }
                Ok(None) => 0,
                Err(error) => return Err(decode_status(error)),
            };
            Route::Shard {
                shard,
                namespace: None,
                term: None,
            }
        }
        // `WriteStream`, which has no message yet
        ShardIn::Header => Route::Shard {
            shard: metadata::read_header_int64(metadata, METADATA_SHARD_ID)?,
            namespace: Some(metadata::read_header(metadata, METADATA_NAMESPACE)?),
            term: None,
        },
    };
    if method.service != health::SERVICE {
        validate_authority(validate, assignments, authority).map_err(refuse)?;
    }
    Ok(route)
}

/// Where a call to `method` of the internal port goes, as the Go server's
/// interceptors and handlers find it: from the `message` of its request,
/// which the transport has read, or None for a client-streaming method, and
/// from its `metadata`.
///
/// The call must name the instance that the server is `bound` to, as in
/// [`instance_id::check`], before anything else of it is read: a field of the
/// request is read with the message, which Go decodes before its interceptor.
pub fn route_internal<'a>(
    method: &Method,
    metadata: &'a HeaderMap,
    message: Option<&[u8]>,
    bound: Option<&str>,
) -> Result<Route<'a>, Status> {
    let field = match method.shard {
        ShardIn::Field { number, .. } => {
            shard_field(message.unwrap_or_default(), number).map_err(decode_status)?
        }
        ShardIn::None | ShardIn::Header => None,
    };
    instance_id::check(method.service, method.name, bound, metadata)
        .map_err(|status| refusal(method, message, status))?;
    Ok(match method.shard {
        ShardIn::None => Route::NoShard,
        // An `int64`, which is 0 when the request leaves it out
        ShardIn::Field { .. } => Route::Shard {
            shard: field.unwrap_or(0),
            namespace: None,
            term: None,
        },
        // `Replicate` and `SendSnapshot`, which have no message yet
        ShardIn::Header => Route::Shard {
            shard: metadata::read_header_int64(metadata, METADATA_SHARD_ID)?,
            namespace: Some(metadata::read_header(metadata, METADATA_NAMESPACE)?),
            term: Some(metadata::read_term(metadata)?),
        },
    })
}

/// Checks the `authority` that a call to the public port was sent to, as Go's
/// `validateAuthority`, when `validate` is on: it must be one that the
/// `assignments` allow, and the call is refused until they come.
///
/// The transport gives a `host` header that isn't UTF-8 as no authority,
/// which is refused as an invalid authority, where Go refuses it as one that
/// no data server has.
pub fn validate_authority(
    validate: bool,
    assignments: &ShardAssignmentsDispatcher,
    authority: Option<&str>,
) -> Result<(), Status> {
    if !validate {
        return Ok(());
    }
    if !assignments.initialized() {
        return Err(ProtocolError::NotInitialized.into());
    }
    let authority = authority::from_header(authority).map_err(|error| {
        Status::new(
            Code::InvalidArgument,
            format!("oxia: invalid authority: {error}"),
        )
    })?;
    if !assignments.has_authority(authority) {
        return Err(Status::new(
            Code::PermissionDenied,
            format!("oxia: unexpected authority {authority:?}"),
        ));
    }
    Ok(())
}

/// What the router answers a call to `method` that it refuses with `status`:
/// Go decodes the request `message` before its checks, so a message that
/// doesn't decode gets `Internal` instead.
fn refusal(method: &Method, message: Option<&[u8]>, status: Status) -> Status {
    match message.map(|message| method.decode(message)) {
        Some(Err(decode)) => decode,
        _ => status,
    }
}

/// The value of the `int64` field `number` of `message`, a request message, or
/// None if the message leaves it out.
///
/// The fields of the message are read as its decode reads them, with
/// buffa's own functions, but for the content of the others, which are
/// skipped: so the read fails only where the decode fails, and takes the last
/// value of the field, as the decode does, from a message that has it more
/// than once.
fn shard_field(mut message: &[u8], number: u32) -> Result<Option<i64>, DecodeError> {
    let mut shard = None;
    while !message.is_empty() {
        let tag = Tag::decode(&mut message)?;
        if tag.field_number() == number {
            check_wire_type(tag, WireType::Varint)?;
            shard = Some(decode_int64(&mut message)?);
        } else {
            skip_field(tag, &mut message)?;
        }
    }
    Ok(shard)
}

#[cfg(test)]
mod tests;
