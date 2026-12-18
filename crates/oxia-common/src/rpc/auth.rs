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

//! The authentication of the calls, from `oxiad/common/rpc/auth`: the options
//! of a port, the interface of the providers that check a token, the cache
//! of the tokens they verified, the interceptor that checks the bearer token
//! of each call, and the verifier of the tokens of an OIDC issuer.
//!
//! Not ported yet: the OIDC provider, and the construction of a provider from
//! the options, which come with it.

use std::future::Future;
use std::pin::Pin;

use oxia_runtime::Runtime;
use serde::Deserialize;

use crate::codec::null_as_default;

mod interceptor;
pub mod oidc;
mod token_cache;

pub use interceptor::{GrpcAuthenticationDelegator, METADATA_AUTHORIZATION_KEY, TOKEN_PREFIX};
pub use token_cache::TokenCache;

#[cfg(test)]
pub(crate) mod tests;

/// The authentication of a port, as Go's `auth.Options`, with the keys of its
/// configuration file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct AuthOptions {
    /// Whether the authentication is on. A provider turns it on.
    pub enabled: Option<bool>,
    /// The provider, such as `oidc`.
    #[serde(deserialize_with = "null_as_default")]
    pub provider: String,
    /// The parameters of the provider, in JSON.
    #[serde(deserialize_with = "null_as_default")]
    pub provider_params: String,
}

impl AuthOptions {
    /// Whether the authentication is on, as Go's `IsEnabled`: with a
    /// provider, else as set, else off.
    pub fn is_enabled(&self) -> bool {
        !self.provider.is_empty() || self.enabled.unwrap_or(false)
    }
}

/// The future of [`AuthenticationProvider::authenticate`].
pub type Authenticated<'a> = Pin<Box<dyn Future<Output = Result<String, AuthError>> + 'a>>;

/// What checks the token of a call, as Go's `AuthenticationProvider`.
pub trait AuthenticationProvider {
    /// The name of the user of `token`, once it's verified. It runs on the
    /// core of `runtime`, whose clock it reads, and on which it fetches what
    /// it needs.
    fn authenticate<'a>(&'a self, runtime: &'a Runtime, token: &'a str) -> Authenticated<'a>;
}

/// Why a provider refused a token. The messages are Go's.
#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    /// The token is refused: Go's `ErrUnauthenticated`, with its message.
    #[error("{0}")]
    Unauthenticated(String),
    /// The verifier of an issuer refuses the token.
    #[error("{0}")]
    Verify(String),
}

impl AuthError {
    /// Whether the error is Go's `ErrUnauthenticated`.
    pub fn is_unauthenticated(&self) -> bool {
        matches!(self, AuthError::Unauthenticated(_))
    }
}
