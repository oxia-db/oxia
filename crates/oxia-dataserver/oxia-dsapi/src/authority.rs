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

//! The check of the authority of a request, from `authority.go`: the address, a
//! `host:port` pair, that the client sent its request to, which the request
//! carries as its `:authority`.

use oxia_error::{ProtocolError, Status};
use oxia_rpc::authority::from_header;

use crate::assignment::ShardAssignmentsDispatcher;

/// Checks the `authority` that a call to the public port was sent to, as Go's
/// `validateAuthority`: it must be one that the `assignments` allow, and every
/// call is refused until they come.
///
/// # Errors
///
/// `NotInitialized` before the assignments come; `InvalidArgument` when the
/// call names no authority, or one that isn't a `host:port` pair; and
/// `PermissionDenied` when the assignments don't allow it.
pub fn check(
    assignments: &ShardAssignmentsDispatcher,
    authority: Option<&str>,
) -> Result<(), Status> {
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

#[cfg(test)]
#[path = "test/authority.rs"]
mod tests;
