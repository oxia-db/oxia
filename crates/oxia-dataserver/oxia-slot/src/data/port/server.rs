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

//! The gRPC server of a port.

use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use compio_tls::rustls::ServerConfig;
use grpc_compio::BoxError;
use grpc_compio::server::Server;
use oxia_async::Tasks;
use oxia_auth::oidc::http::HttpClient;
use oxia_auth::{AuthOptions, new_authentication_provider};
use oxia_config::GrpcPortConfig;
use oxia_net::resolve_bind_address;

use crate::error::SlotError;
use crate::server::build_server;

/// How long the calls that are left on a port that stops may take to end. Every shard is closed by
/// then, and has ended its calls: what still runs only waits for its client, who may never take
/// what is left. The port then cuts the call, where Go's `GracefulStop` waits for ever. A client
/// that is only slow has the time to take what was sent to it, with the status of its call.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// The gRPC server of a port, as its [`GrpcPortConfig`] says: its address, looked up and found free,
/// and its TLS, loaded. Each data slot builds its own from it.
#[derive(Clone)]
pub struct GrpcServer {
    address: SocketAddr,
    tls: Option<Arc<ServerConfig>>,
    authentication: AuthOptions,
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
    pub async fn new(name: &str, config: &GrpcPortConfig) -> Result<Self, SlotError> {
        let tls = config.tls.try_into_server_tls_conf()?;
        let bind_address = &config.bind_address;
        let address = resolve_bind_address(bind_address).await;
        Ok(GrpcServer {
            address: address.map_err(SlotError::bind(name, bind_address))?,
            tls,
            authentication: config.auth.clone(),
        })
    }

    /// The server on a data slot, which has no service yet. What it fetches as it serves is among
    /// `tasks`, those of the slot.
    pub(crate) async fn build(self, tasks: &Rc<Tasks>) -> Result<Server, BoxError> {
        let mut provider = None;
        if self.authentication.is_enabled() {
            let (client, options) = (HttpClient::system(), &self.authentication);
            let made = new_authentication_provider(tasks, &client, options).await;
            let made = made.inspect_err(|error| {
                tracing::error!(?options, %error, "Failed to init authentication provider");
            })?;
            provider = Some(made);
        }
        let server = build_server(self.tls, provider).listen(self.address);
        Ok(server.shutdown_grace(SHUTDOWN_GRACE))
    }
}
