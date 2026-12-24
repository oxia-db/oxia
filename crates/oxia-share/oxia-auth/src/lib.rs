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

mod auth;
pub mod error;
mod interceptor;
pub mod oidc;
mod token_cache;

pub use self::auth::{
    AuthOptions, Authenticated, AuthenticationProvider, PROVIDER_OIDC, SendProvider,
    new_authentication_provider,
};
pub use self::error::{AuthError, ProviderError};
pub use interceptor::{GrpcAuthenticationDelegator, METADATA_AUTHORIZATION_KEY, TOKEN_PREFIX};

// The tests of `auth`, whose helpers the tests of other modules use
#[cfg(test)]
pub(crate) use self::auth::tests;
