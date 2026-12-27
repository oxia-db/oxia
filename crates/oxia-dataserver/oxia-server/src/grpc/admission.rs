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

//! Whether a port admits a call, before its service gets it, as Go's interceptors
//! decide. The public port checks the authority that the call was sent to
//! (`authority.go`), and the internal port the instance of the cluster that the
//! call comes from (`instance_id.go`), so that a server takes no call of another
//! cluster's coordinator or leaders.

use std::rc::Rc;

use grpc_compio::server::Call;
use grpc_compio::service::{Layer, Next};
use http::HeaderMap;
use oxia_ctl::SlotAssignments;
use oxia_error::{Code, ProtocolError, Status};
use oxia_rpc::authority::from_header;
use oxia_rpc::headers::METADATA_INSTANCE_ID;

use super::method::find_method;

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

/// What a slot knows of its server, for the check of the calls that come from the cluster.
pub(crate) trait ServerInstance: 'static {
    /// The instance that the server is bound to, if it is.
    async fn instance_id(&self) -> Option<&str>;

    /// Whether the server closes: no call opens a shard any more.
    fn is_closing(&self) -> bool;
}

/// Checks that a call from the cluster names the instance that the server is bound to, and that one
/// for a shard doesn't come as the server closes.
#[derive(Debug)]
pub(crate) struct InstanceCheck<S>(pub(crate) S);

impl<S: ServerInstance> Layer for InstanceCheck<S> {
    async fn call(&self, call: Call, next: Next<'_>) -> Status {
        let bound = self.0.instance_id().await;
        if let Err(status) = check_instance_id(call.path(), bound, call.headers()) {
            return status;
        }
        // Nothing opens a shard any more. One that no call opened before must not look like one
        // that lost its files, which its leader would send all of them again
        if self.0.is_closing() && find_method(call.path()).is_some() {
            return ProtocolError::ResourceUnavailable.into();
        }
        next.run(call).await
    }
}

/// The service and the method of a call's `path`, empty if it has another
/// form, which no call that goes unchecked has.
fn split_path(path: &str) -> (&str, &str) {
    let path = path
        .strip_prefix('/')
        .and_then(|path| path.rsplit_once('/'));
    path.unwrap_or_default()
}

/// The methods, by service and name, that a call names without an instance
/// id, as Go's `insIDValidationMethodsWhiteList`: the handshake, which binds
/// the server to one, and the health checks.
const UNCHECKED: [(&str, &str); 3] = [
    ("replication.OxiaCoordination", "Handshake"),
    ("grpc.health.v1.Health", "Check"),
    ("grpc.health.v1.Health", "Watch"),
];

/// Checks the instance id of a call to the method of `path`: its `metadata`
/// must name `bound`, the instance that the server is bound to, in the
/// `instance-id` header. It is None, or empty as Go has it, until a handshake
/// binds it.
///
/// The statuses are Go's. The one of a server that isn't bound yet is
/// `ErrNotInitialized`, with its details, which the coordinator retries.
/// The id is quoted with `{:?}` where Go uses `%q`: the two quote a printable
/// id alike, and escape the others each their own way.
fn check_instance_id(path: &str, bound: Option<&str>, metadata: &HeaderMap) -> Result<(), Status> {
    if UNCHECKED.contains(&split_path(path)) {
        return Ok(());
    }
    let Some(bound) = bound.filter(|bound| !bound.is_empty()) else {
        return Err(ProtocolError::NotInitialized.into());
    };
    let mut ids = metadata.get_all(METADATA_INSTANCE_ID).iter();
    let id = match (ids.next(), ids.next()) {
        (None, _) => {
            return Err(Status::new(
                Code::Unauthenticated,
                "oxia: instance id not identified",
            ));
        }
        (Some(id), None) if id.is_empty() => {
            return Err(Status::new(
                Code::InvalidArgument,
                "oxia: instance id must not be empty",
            ));
        }
        (Some(id), None) => id.as_bytes(),
        (Some(_), Some(_)) => {
            return Err(Status::new(
                Code::InvalidArgument,
                format!(
                    "oxia: instance id metadata {METADATA_INSTANCE_ID:?} must be provided only once"
                ),
            ));
        }
    };
    if id != bound.as_bytes() {
        let id = String::from_utf8_lossy(id);
        return Err(Status::new(
            Code::PermissionDenied,
            format!("oxia: unexpected instance id {id:?}"),
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "../test/grpc/admission.rs"]
mod tests;
