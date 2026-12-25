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

//! The check of the instance id of a call of the internal port, as
//! `instance_id.go`: the call names, in its `instance-id` header, the instance
//! of the cluster that it comes from, which must be the one that the server is
//! bound to, so that a server takes no call of another cluster's coordinator
//! or leaders.

use http::HeaderMap;
use oxia_dsapi::headers::METADATA_INSTANCE_ID;
use oxia_error::{Code, ProtocolError, Status};

/// The methods, by service and name, that a call names without an instance
/// id, as Go's `insIDValidationMethodsWhiteList`: the handshake, which binds
/// the server to one, and the health checks.
const UNCHECKED: [(&str, &str); 3] = [
    ("replication.OxiaCoordination", "Handshake"),
    ("grpc.health.v1.Health", "Check"),
    ("grpc.health.v1.Health", "Watch"),
];

/// Checks the instance id of a call to `method` of `service`, as Go's
/// interceptors do before its handler: the call's `metadata` must name
/// `bound`, the instance that the server is bound to, which is None, or empty
/// as Go has it, until a handshake binds it.
///
/// The statuses are Go's. The one of a server that isn't bound yet is
/// `ErrNotInitialized`, with its details, which the coordinator retries.
/// The id is quoted with `{:?}` where Go uses `%q`: the two quote a printable
/// id alike, and escape the others each their own way.
pub(super) fn check(
    service: &str,
    method: &str,
    bound: Option<&str>,
    metadata: &HeaderMap,
) -> Result<(), Status> {
    if UNCHECKED.contains(&(service, method)) {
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
#[path = "../test/service/instance_id.rs"]
mod tests;
