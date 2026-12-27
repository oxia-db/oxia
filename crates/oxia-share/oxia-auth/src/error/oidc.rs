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

//! Why the OIDC provider can't be made of its parameters.

/// Why the provider can't be made of its parameters.
#[derive(Debug, thiserror::Error)]
pub enum OidcError {
    /// The parameters aren't JSON.
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    /// The parameters miss what Go's `Validate` requires.
    #[error("{0}: invalid argument")]
    InvalidArgument(String),
    /// The file of an issuer's keys can't be read or parsed, or has no key.
    #[error("failed to load static key file for issuer {issuer}: {reason}")]
    StaticKeyFile {
        /// The issuer.
        issuer: String,
        /// Why.
        reason: String,
    },
    /// The discovery document of an issuer can't be fetched, or isn't one.
    #[error("failed to create OIDC provider for issuer {issuer}: {reason}")]
    Discovery {
        /// The issuer.
        issuer: String,
        /// Why.
        reason: String,
    },
}
