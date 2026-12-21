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
//! provider verifies before the service sees the call.

use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;

use http::HeaderMap;
use oxia_rt::Runtime;

use super::{AuthError, AuthenticationProvider};
use oxia_error::{Code, Status};

#[cfg(test)]
#[path = "test/interceptor.rs"]
mod tests;

/// The header of a call that carries its token: Go's
/// `MetadataAuthorizationKey`.
pub const METADATA_AUTHORIZATION_KEY: &str = "authorization";

/// The prefix of a bearer token, which the check strips: Go's `TokenPrefix`.
pub const TOKEN_PREFIX: &str = "Bearer ";

/// The check of the calls of a port, with its provider, as Go's
/// `GrpcAuthenticationDelegator`. A server has one on each core.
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

    /// Checks the token of a call with `metadata`, from `peer`, as Go's
    /// unary and stream interceptors do before the handler.
    ///
    /// # Errors
    ///
    /// `Unauthenticated`, with the reason, when the call has no token, or the
    /// provider refuses it.
    pub async fn intercept(
        &self,
        metadata: &HeaderMap,
        peer: Option<SocketAddr>,
    ) -> Result<(), Status> {
        validate_token_with_context(&self.runtime, metadata, peer, &*self.provider)
            .await
            .map(drop)
            .map_err(|error| Status::new(Code::Unauthenticated, error.to_string()))
    }
}

async fn validate_token_with_context(
    runtime: &Runtime,
    metadata: &HeaderMap,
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
    let value = String::from_utf8_lossy(value.as_bytes());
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
