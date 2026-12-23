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

//! What the calls of the public port share.

use std::rc::Rc;

use buffa::DecodeError;
use oxia_error::{Code, LeaderHint, ProtocolError, Status};
use roble::Fs;

use crate::controller::lead::leader_controller::{LeaderController, LeaderError};
use crate::controller::shard_director::{LeaderLookup, ShardDirector};
use crate::rpc::rpc_provider::ReplicationRpc;
use oxia_dsapi::stream::Cancelled;

/// The leader of `shard`, as Go's `resolveLeader`, for a call that must name
/// its shard, or else the error with the leader that the assignments name.
pub(super) fn resolve_leader<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    shard: Option<i64>,
) -> Result<Rc<LeaderController<F, R>>, Status> {
    let shard = shard.ok_or_else(|| Status::new(Code::InvalidArgument, "shard id is required"))?;
    director.leader(shard).map_err(|error| match error {
        ProtocolError::NodeIsNotLeader => not_leader(shard, Some(director.assignments())),
        error => error.into(),
    })
}

/// The status of a request message that doesn't decode, as grpc-go answers it.
#[must_use]
pub fn decode_error(error: DecodeError) -> Status {
    Status::new(
        Code::Internal,
        format!("error decoding the request message: {error}"),
    )
}

impl From<Cancelled> for LeaderError {
    fn from(_: Cancelled) -> Self {
        LeaderError::Cancelled
    }
}

/// The status of `error`, which is logged, as Go's `complain`: not at all
/// for a call that its client cancelled, and at debug level for the
/// failures that redirect the client to another node.
pub(super) fn complain(message: &str, error: impl Into<Status>) -> Status {
    let status = error.into();
    match ProtocolError::from_status(&status) {
        _ if status.code() == Code::Cancelled => {}
        Some(ProtocolError::NodeIsNotLeader | ProtocolError::ResourceUnavailable) => {
            tracing::debug!(error = %status.message(), "{message}");
        }
        _ => tracing::warn!(error = %status.message(), "{message}"),
    }
    status
}

/// `ErrNodeIsNotLeader`, for `shard`, with the leader that the `assignments`
/// name, if any, as Go's `resolveLeader` gives it on the public port.
#[must_use]
pub fn not_leader<L: LeaderLookup + ?Sized>(shard: i64, assignments: Option<&L>) -> Status {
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

#[cfg(test)]
#[path = "../../test/handler/public/public.rs"]
mod tests;
