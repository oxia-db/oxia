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
//! of each call, and the provider of OIDC, the only one, with the verifier of
//! the tokens of its issuers.
//!
//! A server makes its provider once, and each core takes a copy of its own,
//! [`OidcProvider`] being `Send` and `Clone`: the copies share nothing, so
//! each core verifies a token, and fetches the keys of an issuer, on its own.

use std::future::Future;
use std::pin::Pin;

use oxia_runtime::Runtime;
use serde::Deserialize;

use crate::codec::null_as_default;

mod interceptor;
pub mod oidc;
mod token_cache;

pub use interceptor::{GrpcAuthenticationDelegator, METADATA_AUTHORIZATION_KEY, TOKEN_PREFIX};
pub use oidc::{
    ALLOWED_AUDIENCE_DEFAULT_VALUE, DEFAULT_USER_NAME_CALM, IssuerConfig, OidcOptions, OidcProvider,
};
pub use token_cache::TokenCache;

#[cfg(test)]
pub(crate) mod tests;

/// The provider of OIDC, as Go's `ProviderOIDC`.
pub const PROVIDER_OIDC: &str = "oidc";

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

/// The provider of `options`, as Go's `NewAuthenticationProvider`: OIDC's,
/// which fetches the discovery document of each issuer that has no static
/// key, on `runtime`.
///
/// # Errors
///
/// `NotImplemented` for a provider other than OIDC, and those of
/// [`OidcProvider::new`].
pub async fn new_authentication_provider(
    runtime: &Runtime,
    options: &AuthOptions,
) -> Result<OidcProvider, AuthError> {
    match options.provider.as_str() {
        PROVIDER_OIDC => OidcProvider::new(runtime, &options.provider_params).await,
        _ => Err(AuthError::NotImplemented),
    }
}

/// Why a provider couldn't be made, or refused a token. The messages are Go's.
#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    /// The provider isn't one that the server has: Go's `ErrNotImplemented`.
    #[error("not implemented: authentication provider")]
    NotImplemented,
    /// The parameters are refused: Go's `ErrInvalidArgument`, with its
    /// message.
    #[error("{0}")]
    InvalidArgument(String),
    /// The token is refused: Go's `ErrUnauthenticated`, with its message.
    #[error("{0}")]
    Unauthenticated(String),
    /// The parameters, or the claims of a token, aren't the JSON expected.
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    /// The claims of a token aren't base64.
    #[error(transparent)]
    Base64(#[from] base64::DecodeError),
    /// The verifier of an issuer refuses the token.
    #[error("{0}")]
    Verify(String),
    /// The discovery document of an issuer couldn't be fetched.
    #[error("failed to create OIDC provider for issuer {issuer}: {reason}")]
    Discovery {
        /// The issuer.
        issuer: String,
        /// Why.
        reason: String,
    },
    /// The static keys of an issuer couldn't be loaded.
    #[error("failed to load static key file for issuer {issuer}: {source}")]
    StaticKeyFile {
        /// The issuer.
        issuer: String,
        /// Why.
        source: Box<AuthError>,
    },
    /// A file of keys couldn't be read or parsed.
    #[error("{0}")]
    KeyFile(String),
}

impl AuthError {
    /// Whether the error is Go's `ErrUnauthenticated`.
    pub fn is_unauthenticated(&self) -> bool {
        matches!(self, AuthError::Unauthenticated(_))
    }

    /// Whether the error is Go's `ErrInvalidArgument`.
    pub fn is_invalid_argument(&self) -> bool {
        matches!(self, AuthError::InvalidArgument(_))
    }

    fn unauthenticated(message: &str) -> AuthError {
        AuthError::Unauthenticated(format!("{message}: unauthenticated"))
    }

    fn invalid_argument(message: &str) -> AuthError {
        AuthError::InvalidArgument(format!("{message}: invalid argument"))
    }
}
