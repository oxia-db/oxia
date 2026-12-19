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
//! of a port, the interface of the providers that check a token and their
//! construction from the options, the cache of the tokens they verified, the
//! interceptor that checks the bearer token of each call, and the OIDC
//! provider.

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

use oidc::http::HttpClient;
use oidc::{OidcError, OidcProvider};

/// The name of the OIDC provider in [`AuthOptions::provider`]: Go's
/// `ProviderOIDC`.
pub const PROVIDER_OIDC: &str = "oidc";

/// A provider that a thread can hand to another, as a server makes those of
/// its cores before it starts them.
pub type SendProvider = Box<dyn AuthenticationProvider + Send>;

/// The provider of `options`, as Go's `NewAuthenticationProvider`. The OIDC
/// provider fetches the discovery document of each issuer that has no static
/// key file with `client`, on `runtime`.
///
/// A provider keeps the tokens that it verified and the keys that it fetched
/// for itself: each core of a server makes its own.
///
/// # Errors
///
/// [`ProviderError::NotImplemented`] for a provider other than
/// [`PROVIDER_OIDC`], which includes none, and those of [`OidcProvider::new`].
pub async fn new_authentication_provider(
    runtime: &Runtime,
    client: &HttpClient,
    options: &AuthOptions,
) -> Result<SendProvider, ProviderError> {
    match options.provider.as_str() {
        PROVIDER_OIDC => {
            let provider = OidcProvider::new(runtime, client, &options.provider_params).await?;
            Ok(Box::new(provider))
        }
        _ => Err(ProviderError::NotImplemented),
    }
}

/// Why [`new_authentication_provider`] can't make the provider of the
/// options.
#[derive(Debug, thiserror::Error)]
pub enum ProviderError {
    /// The options name no provider that Oxia has: Go's `ErrNotImplemented`,
    /// with its message.
    #[error("not implemented: authentication provider")]
    NotImplemented,
    /// The OIDC provider can't be made of its parameters.
    #[error(transparent)]
    Oidc(#[from] OidcError),
}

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
    #[must_use]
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
    #[must_use]
    pub fn is_unauthenticated(&self) -> bool {
        matches!(self, AuthError::Unauthenticated(_))
    }
}
