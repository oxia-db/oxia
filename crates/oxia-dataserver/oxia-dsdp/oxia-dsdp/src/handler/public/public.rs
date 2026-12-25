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

use crate::controller::shard_director::{LeaderLookup, ShardDirector};
use crate::controller::term::Role;
use crate::error::ShardError;
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::shard::ShardHandle;

/// The shard of a call of a client, and where its clients find its leader if this
/// server's isn't.
pub(super) struct Called<'a, F: Fs + 'static, R: ReplicationRpc + 'static> {
    pub(super) shard: Rc<ShardHandle<F, R>>,
    assignments: &'a dyn LeaderLookup,
}

impl<'a, F: Fs + 'static, R: ReplicationRpc + 'static> Called<'a, F, R> {
    /// The shard `shard`, for a call that must name its shard, as Go's `resolveLeader`.
    ///
    /// # Errors
    ///
    /// The shard isn't on this core: the status has the leader that the assignments name.
    pub(super) fn find(
        director: &'a ShardDirector<F, R>,
        shard: Option<i64>,
    ) -> Result<Self, Status> {
        let id = shard.ok_or_else(|| Status::new(Code::InvalidArgument, "shard id is required"))?;
        let assignments = director.assignments();
        match director.leader(id) {
            Ok(shard) => Ok(Called { shard, assignments }),
            Err(ShardError::NotLeader { .. }) => Err(not_leader(id, assignments)),
            Err(error) => Err(error.into()),
        }
    }

    /// The status of `error`, of a call that failed `message`, which it logs. The clients
    /// of a shard that another member leads get the leader that the assignments name, as
    /// Go's `resolveLeader` gives it: not those of one that has no leader yet, or whose
    /// writes are frozen for a split, as they wait for the next assignments.
    pub(super) fn complain(&self, message: &str, error: ShardError) -> Status {
        match error {
            ShardError::NotLeader {
                role: Role::NotMember | Role::Follower,
            } => not_leader(self.shard.shard(), self.assignments),
            error => complain(message, error),
        }
    }
}

/// The status of a request message that doesn't decode, as grpc-go answers it.
#[must_use]
pub fn decode_error(error: DecodeError) -> Status {
    Status::new(
        Code::Internal,
        format!("error decoding the request message: {error}"),
    )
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
fn not_leader(shard: i64, assignments: &dyn LeaderLookup) -> Status {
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
