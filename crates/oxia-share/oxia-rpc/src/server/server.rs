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

//! The gRPC server of a port, before it is built.

use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;

use oxia_auth::AuthOptions;
use oxia_net::resolve_bind_address;
use oxia_tls::rustls::ServerConfig;

use super::GrpcPortConfig;
use crate::error::GrpcServerError;

#[cfg(test)]
#[path = "../test/server/server.rs"]
mod tests;

/// The gRPC server of a port, as its [`GrpcPortConfig`] says: its address, looked up and found free,
/// its TLS, loaded, and how it checks the tokens. Each slot that serves the port builds a server of its
/// own from it.
#[derive(Clone)]
pub struct GrpcServer {
    /// Its address, which no other server has.
    pub address: SocketAddr,
    /// Its TLS, if any.
    pub tls: Option<Arc<ServerConfig>>,
    /// How it checks the tokens of the calls.
    pub authentication: AuthOptions,
}

impl fmt::Debug for GrpcServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GrpcServer")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl GrpcServer {
    /// The server of the port `name` of `config`, whose address no other server has.
    ///
    /// # Errors
    ///
    /// If its TLS can't be configured, or if its address isn't one, or is taken.
    pub async fn new(name: &str, config: &GrpcPortConfig) -> Result<Self, GrpcServerError> {
        let tls = config.tls.try_into_server_tls_conf()?;
        let bind_address = &config.bind_address;
        let address = resolve_bind_address(bind_address).await;
        Ok(GrpcServer {
            address: address.map_err(|source| GrpcServerError::BindFailed {
                name: name.to_owned(),
                bind_address: bind_address.clone(),
                source,
            })?,
            tls,
            authentication: config.auth.clone(),
        })
    }
}
