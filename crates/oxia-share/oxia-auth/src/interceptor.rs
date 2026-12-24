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

//! The check of the token of each call, as Go's `interceptor.go`: the call
//! carries it in its `authorization` header, as a bearer token, which the
//! provider verifies before the service sees the call. The check is a
//! grpc-compio [`Interceptor`], which a server runs on every call, before it
//! routes it, as an [`InterceptorLayer`](grpc_compio::service::InterceptorLayer).

use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;

use grpc_compio::metadata::MetadataMap;
use grpc_compio::service::Interceptor;
use grpc_compio::{Request, Status};
use oxia_rt::Runtime;

use super::AuthenticationProvider;
use crate::error::AuthError;

#[cfg(test)]
#[path = "test/interceptor.rs"]
mod tests;

/// The header of a call that carries its token: Go's
/// `MetadataAuthorizationKey`.
pub const METADATA_AUTHORIZATION_KEY: &str = "authorization";

/// The prefix of a bearer token, which the check strips: Go's `TokenPrefix`.
pub const TOKEN_PREFIX: &str = "Bearer ";

/// The check of the calls of a port, with its provider, as Go's
/// `GrpcAuthenticationDelegator`. As an [`Interceptor`], it stands for both
/// of Go's unary and stream interceptors: grpc-compio runs it before the
/// handler of every call, whatever its type. A server has one on each core.
pub struct GrpcAuthenticationDelegator {
    runtime: Runtime,
    provider: Rc<dyn AuthenticationProvider>,
}

impl fmt::Debug for GrpcAuthenticationDelegator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GrpcAuthenticationDelegator")
            .finish_non_exhaustive()
    }
}

impl GrpcAuthenticationDelegator {
    /// The check of the calls with `provider`, on the core of `runtime`, as
    /// Go's `NewGrpcAuthenticationDelegator`.
    pub fn new(runtime: Runtime, provider: Rc<dyn AuthenticationProvider>) -> Self {
        GrpcAuthenticationDelegator { runtime, provider }
    }
}

impl Interceptor for GrpcAuthenticationDelegator {
    /// Checks the token of `request`, from the peer of its connection, and
    /// passes the call on unchanged. A refusal ends it with
    /// `Unauthenticated` and the reason: the call has no peer or no token,
    /// or the provider refuses the token.
    async fn call(&self, request: Request<()>) -> Result<Request<()>, Status> {
        let peer = request.remote_addr();
        let validated =
            validate_token_with_context(&self.runtime, request.metadata(), peer, &*self.provider);
        validated
            .await
            .map(|_| request)
            .map_err(|error| Status::unauthenticated(error.to_string()))
    }
}

async fn validate_token_with_context(
    runtime: &Runtime,
    metadata: &MetadataMap,
    peer: Option<SocketAddr>,
    provider: &dyn AuthenticationProvider,
) -> Result<String, AuthError> {
    let Some(peer) = peer else {
        return Err(AuthError::Unauthenticated(
            "unauthenticated: metadata fetch failed".to_owned(),
        ));
    };
    let Some(value) = metadata.get(METADATA_AUTHORIZATION_KEY) else {
        tracing::debug!(%peer, "Receive empty token from the client");
        return Err(AuthError::Unauthenticated(
            "unauthenticated: empty token".to_owned(),
        ));
    };
    let value = String::from_utf8_lossy(value.as_encoded_bytes());
    let token = value.strip_prefix(TOKEN_PREFIX).unwrap_or(&value);
    match provider.authenticate(runtime, token).await {
        Ok(user_name) => Ok(user_name),
        Err(error) => {
            tracing::debug!(%peer, token = redact_token(token), "Failed to authenticate token");
            Err(error)
        }
    }
}

fn redact_token(token: &str) -> String {
    const SUFFIX_LEN: usize = 8;
    const PREFIX: &str = "[REDACTED]";
    if token.len() <= SUFFIX_LEN {
        return PREFIX.to_owned();
    }
    let suffix = String::from_utf8_lossy(&token.as_bytes()[token.len() - SUFFIX_LEN..]);
    format!("{PREFIX}{suffix}")
}
