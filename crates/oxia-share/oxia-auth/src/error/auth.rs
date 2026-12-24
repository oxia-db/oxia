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

//! Why a provider can't be made, or refused a token.

use crate::error::OidcError;

/// Why [`new_authentication_provider`](crate::new_authentication_provider) can't make the provider of the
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
