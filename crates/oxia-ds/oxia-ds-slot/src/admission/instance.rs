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
use grpc_compio::service::{Interceptor, Next};
use oxia_error::{Code, ProtocolError, Status};
use oxia_rpc::headers::METADATA_INSTANCE_ID;

use crate::route::find_method;

/// What a slot knows of its server, for the check of the calls that come from the cluster.
pub(crate) trait ServerInstance: 'static {
    /// The instance that the server is bound to, if it is.
    fn instance_id(&self) -> Option<&str>;

    /// Whether the server closes: no call opens a shard any more.
    fn is_closing(&self) -> bool;
}

/// The paths of the methods that a call names without an instance id, as Go's
/// `insIDValidationMethodsWhiteList`: the handshake, which binds the server to one, and the health
/// checks.
const UNCHECKED: [&str; 3] = [
    "/replication.OxiaCoordination/Handshake",
    "/grpc.health.v1.Health/Check",
    "/grpc.health.v1.Health/Watch",
];

/// Checks that a call from the cluster names the instance that the server is bound to, once, in its
/// `instance-id` header, and then that one for a shard doesn't come as the server closes.
///
/// The statuses are Go's. The one of a server that isn't bound yet, or to an empty id, as Go has it, is
/// `ErrNotInitialized`, with its details, which the coordinator retries. An unexpected id is quoted
/// with `{:?}` where Go uses `%q`: the two quote a printable id alike, and escape the others each their
/// own way.
#[derive(Debug)]
pub(crate) struct InstanceControl<S>(pub(crate) S);

impl<S: ServerInstance> Interceptor for InstanceControl<S> {
    async fn call(&self, call: Call, next: Next<'_>) -> Status {
        if !UNCHECKED.contains(&call.path()) {
            let bound = self.0.instance_id().filter(|bound| !bound.is_empty());
            let Some(bound) = bound else {
                return ProtocolError::NotInitialized.into();
            };
            let mut ids = call.headers().get_all(METADATA_INSTANCE_ID).iter();
            let id = match (ids.next(), ids.next()) {
                (None, _) => {
                    let message = "oxia: instance id not identified";
                    return Status::new(Code::Unauthenticated, message);
                }
                (Some(_), Some(_)) => {
                    let message = format!(
                        "oxia: instance id metadata {METADATA_INSTANCE_ID:?} must be provided only once"
                    );
                    return Status::new(Code::InvalidArgument, message);
                }
                (Some(id), None) => id.as_bytes(),
            };
            if id.is_empty() {
                let message = "oxia: instance id must not be empty";
                return Status::new(Code::InvalidArgument, message);
            }
            if id != bound.as_bytes() {
                let id = String::from_utf8_lossy(id);
                let message = format!("oxia: unexpected instance id {id:?}");
                return Status::new(Code::PermissionDenied, message);
            }
        }
        // Nothing opens a shard any more. One that no call opened before must not look like one
        // that lost its files, which its leader would send all of them again
        if self.0.is_closing() && find_method(call.path()).is_some() {
            return ProtocolError::ResourceUnavailable.into();
        }
        next.run(call).await
    }
}

#[cfg(test)]
#[path = "../test/admission/instance.rs"]
mod tests;
