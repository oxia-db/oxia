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

//! The security of the connections, from `common/security`.
//!
//! Not ported yet: the TLS configurations that the options make, which come
//! with TLS.

use serde::Deserialize;

use crate::codec::null_as_default;

#[cfg(test)]
mod tests;

/// The TLS of a port or of a client, as Go's `TLSOptions`, with the keys of
/// its configuration file.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct TlsOptions {
    /// Whether TLS is on. When it isn't set, TLS is on with a certificate.
    pub enabled: Option<bool>,
    /// The path of the certificate.
    #[serde(deserialize_with = "null_as_default")]
    pub cert_file: String,
    /// The path of the private key.
    #[serde(deserialize_with = "null_as_default")]
    pub key_file: String,
    /// The cipher suites, by their IANA numbers.
    #[serde(deserialize_with = "null_as_default")]
    pub cipher_suites: Vec<u16>,
    /// The least version of TLS, such as `0x0303` for TLS 1.2.
    #[serde(deserialize_with = "null_as_default")]
    pub min_version: u16,
    /// The greatest version of TLS.
    #[serde(deserialize_with = "null_as_default")]
    pub max_version: u16,
    /// The path of the certificates of the trusted authorities. When it isn't
    /// set, those of the system.
    #[serde(deserialize_with = "null_as_default")]
    pub trusted_ca_file: String,
    /// Whether a client takes any certificate of the server.
    #[serde(deserialize_with = "null_as_default")]
    pub insecure_skip_verify: bool,
    /// The name that a client expects of the server.
    #[serde(deserialize_with = "null_as_default")]
    pub server_name: String,
    /// Whether a server requires the certificate of the clients.
    #[serde(deserialize_with = "null_as_default")]
    pub client_auth: bool,
}

impl TlsOptions {
    /// Whether TLS is on, as Go's `IsEnabled`: as set, else with a
    /// certificate.
    pub fn is_enabled(&self) -> bool {
        self.enabled.unwrap_or(!self.cert_file.is_empty())
    }
}
