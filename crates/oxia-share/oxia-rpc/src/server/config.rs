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

//! The configuration of a gRPC port.

use oxia_auth::AuthOptions;
use oxia_tls::TlsOptions;
use oxia_yaml::{fill_unset, null_as_default};
use serde::Deserialize;

#[cfg(test)]
#[path = "../test/server/config.rs"]
mod tests;

/// A gRPC port of a data server or of a coordinator, public or internal, as Go's `PublicServerOptions` and
/// `InternalServerOptions`: its address, its authentication and its TLS.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct GrpcPortConfig {
    /// The address that the port listens on, as `host:port`.
    #[serde(deserialize_with = "null_as_default")]
    pub bind_address: String,
    /// The authentication of the calls.
    #[serde(deserialize_with = "null_as_default")]
    pub auth: AuthOptions,
    /// The TLS of the connections.
    #[serde(deserialize_with = "null_as_default")]
    pub tls: TlsOptions,
}

impl GrpcPortConfig {
    /// Gives the keys that aren't set the values of `other`, as [`fill_unset`] does.
    pub fn merge(&mut self, other: Self) {
        let Self {
            bind_address,
            auth,
            tls,
        } = other;
        fill_unset(&mut self.bind_address, bind_address);
        self.auth.merge(auth);
        self.tls.merge(tls);
    }

    /// Gives the keys that aren't set their default, as Go's `WithDefault`: the port listens on
    /// `port`, on every address of the host.
    pub fn fill_defaults(&mut self, port: u16) {
        if self.bind_address.is_empty() {
            self.bind_address = format!("0.0.0.0:{port}");
        }
    }
}
