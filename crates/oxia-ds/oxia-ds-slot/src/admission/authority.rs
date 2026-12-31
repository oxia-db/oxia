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

//! Whether the public port admits a call, by the authority that it was sent to, as Go's interceptor
//! (`authority.go`).

use std::rc::Rc;

use grpc_compio::server::Call;
use grpc_compio::service::{Interceptor, Next};
use oxia_error::{ProtocolError, Status};
use oxia_rpc::authority::from_header;

use crate::assignments::SlotAssignments;

#[cfg(test)]
#[path = "../test/admission/authority.rs"]
mod tests;

/// Checks the authority that a call to the public port was sent to, when
/// `validate` is on, as Go's `validateAuthority`: it must be one that the
/// assignments allow, and every call is refused until they come.
///
/// The statuses are `NotInitialized` before the assignments come;
/// `InvalidArgument` when the call names no authority, or one that isn't a
/// `host:port` pair; and `PermissionDenied` when the assignments don't allow it.
#[derive(Debug)]
pub(crate) struct AuthorityControl {
    /// The slot's assignments.
    pub(crate) assignments: Rc<SlotAssignments>,
    /// Whether the authority must be one that they allow.
    pub(crate) validate: bool,
}

impl Interceptor for AuthorityControl {
    async fn call(&self, call: Call, next: Next<'_>) -> Status {
        if self.validate {
            if !self.assignments.initialized() {
                return ProtocolError::NotInitialized.into();
            }
            let authority = match from_header(call.authority()) {
                Ok(authority) => authority,
                Err(error) => {
                    return Status::invalid_argument(format!("oxia: invalid authority: {error}"));
                }
            };
            if !self.assignments.has_authority(authority) {
                let message = format!("oxia: unexpected authority {authority:?}");
                return Status::permission_denied(message);
            }
        }
        next.run(call).await
    }
}
