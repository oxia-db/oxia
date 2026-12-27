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

//! The check of the authority that a call to the public port was sent to, as Go's interceptor
//! (`authority.go`).

use std::rc::Rc;

use grpc_compio::server::Call;
use grpc_compio::service::{Layer, Next};
use oxia_ctl::SlotAssignments;
use oxia_error::{ProtocolError, Status};
use oxia_rpc::authority::from_header;

#[cfg(test)]
#[path = "../../../test/slot/data/port/authority.rs"]
mod tests;

/// The authority that a call was sent to, if it names one, which the request of
/// a `GetShardAssignments` carries: no other service needs it.
#[derive(Debug, Clone)]
pub(crate) struct CalledAuthority(pub(crate) Option<String>);

/// The end of the path of the method, of the service under both of its names.
const GET_SHARD_ASSIGNMENTS: &str = "/GetShardAssignments";

/// Checks the authority that a call to the public port was sent to, when
/// `validate` is on: it must be one that the assignments allow, and the call
/// is refused until they come.
#[derive(Debug)]
pub(crate) struct AuthorityCheck {
    /// The slot's assignments.
    pub(crate) assignments: Rc<SlotAssignments>,
    /// Whether the authority must be one that they allow.
    pub(crate) validate: bool,
}

impl Layer for AuthorityCheck {
    async fn call(&self, mut call: Call, next: Next<'_>) -> Status {
        // A probe comes to the address of the server itself, before the
        // assignments too
        if self.validate
            && !call.path().starts_with("/grpc.health.v1.Health/")
            && let Err(refused) = check_authority(&self.assignments, call.authority())
        {
            return refused;
        }
        if call.path().ends_with(GET_SHARD_ASSIGNMENTS) {
            let authority = CalledAuthority(call.authority().map(str::to_owned));
            call.extensions_mut().insert(authority);
        }
        next.run(call).await
    }
}

/// Checks the `authority` that a call to the public port was sent to, as Go's
/// `validateAuthority`: it must be one that the `assignments` allow, and every
/// call is refused until they come.
///
/// # Errors
///
/// `NotInitialized` before the assignments come; `InvalidArgument` when the
/// call names no authority, or one that isn't a `host:port` pair; and
/// `PermissionDenied` when the assignments don't allow it.
fn check_authority(assignments: &SlotAssignments, authority: Option<&str>) -> Result<(), Status> {
    if !assignments.initialized() {
        return Err(ProtocolError::NotInitialized.into());
    }
    let authority = from_header(authority)
        .map_err(|error| Status::invalid_argument(format!("oxia: invalid authority: {error}")))?;
    if !assignments.has_authority(authority) {
        let message = format!("oxia: unexpected authority {authority:?}");
        return Err(Status::permission_denied(message));
    }
    Ok(())
}
