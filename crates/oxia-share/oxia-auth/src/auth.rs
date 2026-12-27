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

use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

use oxia_async::Tasks;
use serde::Deserialize;

use oxia_yaml::{fill_unset, null_as_default};

use super::oidc::OidcProvider;
use super::oidc::http::HttpClient;
use crate::error::{AuthError, ProviderError};

/// The name of the OIDC provider in [`AuthOptions::provider`]: Go's
/// `ProviderOIDC`.
pub const PROVIDER_OIDC: &str = "oidc";

/// The provider of `options`, as Go's `NewAuthenticationProvider`. The OIDC
/// provider fetches the discovery document of each issuer that has no static
/// key file with `client`, and keys in `tasks`, those of its owner.
///
/// A provider keeps the tokens that it verified and the keys that it fetched
/// for itself: each core of a server makes its own.
///
/// # Errors
///
/// [`ProviderError::NotImplemented`] for a provider other than
/// [`PROVIDER_OIDC`], which includes none, and [`ProviderError::Oidc`] if that one can't be made of
/// its parameters.
pub async fn new_authentication_provider(
    tasks: &Rc<Tasks>,
    client: &HttpClient,
    options: &AuthOptions,
) -> Result<Rc<dyn AuthenticationProvider>, ProviderError> {
    match options.provider.as_str() {
        PROVIDER_OIDC => {
            let provider = OidcProvider::try_new(tasks, client, &options.provider_params).await?;
            Ok(Rc::new(provider))
        }
        _ => Err(ProviderError::NotImplemented),
    }
}

#[cfg(test)]
#[path = "test/auth.rs"]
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
    /// Gives the options that aren't set the values of `other`, as
    /// [`fill_unset`] does.
    pub fn merge(&mut self, other: Self) {
        let Self {
            enabled,
            provider,
            provider_params,
        } = other;
        fill_unset(&mut self.enabled, enabled);
        fill_unset(&mut self.provider, provider);
        fill_unset(&mut self.provider_params, provider_params);
    }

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
    /// The name of the user of `token`, once it's verified.
    fn authenticate<'a>(&'a self, token: &'a str) -> Authenticated<'a>;
}
