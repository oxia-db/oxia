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

//! What each port checks of a call before its service gets it, as Go's
//! interceptors do.

use std::rc::Rc;

use grpc_compio::server::{Call, SlotContext};
use grpc_compio::service::{Layer, Next};
use oxia_dsapi::assignment::ShardAssignmentsDispatcher;
use oxia_dsapi::method::{ShardIn, ShardMethod, find_method};
use oxia_dsapi::{authority, instance_id};
use oxia_dscp::slots::Data;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_dsdp::slots::DataSlot;
use oxia_error::Status;
use roble::Fs;

/// The authority that a call was sent to, if it names one, which the request of
/// a `GetShardAssignments` carries: no other service needs it.
#[derive(Debug, Clone)]
pub(super) struct CalledAuthority(pub(super) Option<String>);

/// The refusal of the authority of a call whose method Go checks the shard of
/// first: the service answers it once the call names its shard, and the
/// handler answers a call that doesn't, as Go's does.
#[derive(Debug, Clone)]
pub(super) struct AuthorityRefusal {
    pub(super) status: Status,
    pub(super) method: ShardMethod,
}

/// The end of the path of the method, of the service under both of its names.
const GET_SHARD_ASSIGNMENTS: &str = "/GetShardAssignments";

/// Checks the authority that a call to the public port was sent to, when
/// `validate` is on: it must be one that the assignments allow, and the call
/// is refused until they come.
#[derive(Debug)]
pub(crate) struct AuthorityCheck {
    /// The slot's copy of the assignments.
    pub(crate) assignments: Rc<ShardAssignmentsDispatcher>,
    /// Whether the authority must be one that they allow.
    pub(crate) validate: bool,
}

impl Layer for AuthorityCheck {
    async fn call(&self, mut call: Call, next: Next<'_>) -> Status {
        // A probe comes to the address of the server itself, before the
        // assignments too
        if self.validate && !call.path().starts_with("/grpc.health.v1.Health/") {
            let validated = authority::check(&self.assignments, call.authority());
            if let Err(status) = validated {
                let Some(method) = find_method(call.path()).filter(checks_the_shard_first) else {
                    return status;
                };
                call.extensions_mut()
                    .insert(AuthorityRefusal { status, method });
            }
        }
        if call.path().ends_with(GET_SHARD_ASSIGNMENTS) {
            let authority = CalledAuthority(call.authority().map(str::to_owned));
            call.extensions_mut().insert(authority);
        }
        next.run(call).await
    }
}

/// Whether Go checks the shard of a call to `method` before its authority: the
/// `shard-id` header of `WriteStream`, and the optional shard of the others.
fn checks_the_shard_first(method: &ShardMethod) -> bool {
    matches!(
        method.shard,
        ShardIn::Header | ShardIn::Field { optional: true, .. }
    )
}

/// Checks that a call to the internal port names the instance that the server
/// is bound to.
#[derive(Debug)]
pub(crate) struct InstanceCheck<F: Fs + 'static, R: ReplicationRpc + 'static> {
    /// The data slot of the port, which knows the instance.
    pub(crate) slot_ctx: SlotContext<Data<F, R>>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Layer for InstanceCheck<F, R> {
    async fn call(&self, call: Call, next: Next<'_>) -> Status {
        let bound = DataSlot::fetch_instance_id(&self.slot_ctx).await;
        let (service, method) = split_path(call.path());
        match instance_id::check(service, method, bound, call.headers()) {
            Ok(()) => next.run(call).await,
            Err(status) => status,
        }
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

#[cfg(test)]
#[path = "../test/service/checks.rs"]
mod tests;
