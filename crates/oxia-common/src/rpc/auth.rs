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

//! The authentication of the calls, from `oxiad/common/rpc/auth`.
//!
//! Not ported yet: the providers, and the interceptors that ask them, which
//! come with the authentication.

use serde::Deserialize;

use crate::codec::null_as_default;

mod token_cache;

pub use token_cache::TokenCache;

#[cfg(test)]
mod tests;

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
