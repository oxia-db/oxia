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
//! The calls that a data server serves on the slot of their shard
use std::iter;
use std::net::TcpListener;
use std::num::NonZeroUsize;
use std::sync::Arc;

use oxia_auth::oidc::http::HttpClient;
use oxia_auth::{AuthOptions, ProviderError, SendProvider, new_authentication_provider};
use oxia_rt::Runtime;
use oxia_tls::rustls::ServerConfig;

use super::error::StartError;
use crate::option::PortOptions;

/// A port of the server on one data slot, which accepts its connections on a
/// socket of its own.
pub(crate) struct Port {
    pub(crate) socket: TcpListener,
    pub(crate) tls: Option<Arc<ServerConfig>>,
    pub(crate) authentication: Option<SendProvider>,
}

/// Configures the TLS and the authentication of the port `name` of `options`,
/// and binds it, for each of the `count` data slots.
pub(super) async fn bind(
    runtime: &Runtime,
    name: &str,
    options: &PortOptions,
    count: NonZeroUsize,
) -> Result<Vec<Port>, StartError> {
    let tls = options.tls.try_into_server_tls_conf()?;
    let providers = providers(runtime, &options.auth, count.get()).await?;
    let sockets = oxia_http::bind(name, &options.bind_address, count).await?;
    let ports = iter::zip(sockets, providers).map(|(socket, authentication)| Port {
        socket,
        tls: tls.clone(),
        authentication,
    });
    Ok(ports.collect())
}

/// The number of the port that `ports` listen on.
pub(super) fn number(ports: &[Port]) -> u16 {
    let address = ports[0].socket.local_addr();
    address.expect("a bound socket has an address").port()
}

/// The authentication provider of `options` for each of the `count` slots, as
/// Go's `NewAuthenticationProvider`, if they enable it.
async fn providers(
    runtime: &Runtime,
    options: &AuthOptions,
    count: usize,
) -> Result<Vec<Option<SendProvider>>, ProviderError> {
    if !options.is_enabled() {
        return Ok(iter::repeat_with(|| None).take(count).collect());
    }
    let client = HttpClient::system();
    let mut providers = Vec::with_capacity(count);
    for _ in 0..count {
        match new_authentication_provider(runtime, &client, options).await {
            Ok(provider) => providers.push(Some(provider)),
            Err(error) => {
                tracing::error!(?options, %error, "Failed to init authentication provider");
                return Err(error);
            }
        }
    }
    Ok(providers)
}
