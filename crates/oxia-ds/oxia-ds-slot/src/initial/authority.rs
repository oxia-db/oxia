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

//! Whom the clients are told to call: no coordinator has named the leaders, so it is the authority that
//! they called, as they reach the server by it.

use grpc_compio::server::Call;
use grpc_compio::service::{Interceptor, Next};
use oxia_error::Status;
use oxia_rpc::authority;
use oxia_rpc::error::AuthorityError;

/// The authority that a call was sent to, if it names one: what [`NoteAuthority`] adds to its request.
#[derive(Debug, Clone)]
pub(crate) struct CalledAuthority(pub(crate) Option<String>);

/// The end of the path of the method, of the service under both of its names.
const GET_SHARD_ASSIGNMENTS: &str = "/GetShardAssignments";

/// Notes the [`CalledAuthority`] of each `GetShardAssignments`, whose answer names it. It refuses
/// nothing.
#[derive(Debug)]
pub(crate) struct NoteAuthority;

impl Interceptor for NoteAuthority {
    async fn call(&self, mut call: Call, next: Next<'_>) -> Status {
        if call.path().ends_with(GET_SHARD_ASSIGNMENTS) {
            let authority = CalledAuthority(call.authority().map(str::to_owned));
            call.extensions_mut().insert(authority);
        }
        next.run(call).await
    }
}

/// The leader of the initial shards of the server, as a client gets it: the authority that it
/// `called`.
///
/// # Errors
///
/// As in Go, `Internal` for a request without an authority, and `InvalidArgument` for one that
/// isn't a `host:port` pair.
pub(crate) fn leader_of_initial_shards(
    called: Option<&CalledAuthority>,
) -> Result<Vec<u8>, Status> {
    let called = called.and_then(|CalledAuthority(authority)| authority.as_deref());
    let leader = authority::from_header(called).map_err(|error| match error {
        AuthorityError::NotIdentified => Status::internal("oxia: authority not identified"),
        error => Status::invalid_argument(format!("oxia: invalid authority address: {error}")),
    })?;
    Ok(leader.as_bytes().to_vec())
}
