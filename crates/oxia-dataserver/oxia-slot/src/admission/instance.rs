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

//! The check of the instance of the cluster that a call comes from, as Go's interceptor
//! (`instance_id.go`), so that a server takes no call of another cluster's coordinator or leaders. The
//! data slots and the ctl slot make it, each before its services get the call.

use grpc_compio::server::Call;
use grpc_compio::service::{Layer, Next};
use http::HeaderMap;
use oxia_error::{Code, ProtocolError, Status};
use oxia_rpc::headers::METADATA_INSTANCE_ID;

use crate::route::find_method;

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
pub(crate) struct InstanceControl<S>(pub(crate) S);

impl<S: ServerInstance> Layer for InstanceControl<S> {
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
#[path = "../test/admission/instance.rs"]
mod tests;
