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

//! A data server that runs beside its node, on a task of its own.

use std::error::Error;
use std::io;
use std::net::{Ipv4Addr, TcpListener, UdpSocket};
use std::time::Duration;

use grpc_compio::Request;
use oxia_ds_config::Config;
use oxia_ds_server::{CancellationToken, DataServer, Lifecycle};
use oxia_ds_shard::replication::{ReplicationProvider, ReplicationProviderFactory};
use oxia_proto::grpc::health::v1::HealthCheckRequest;
use oxia_proto::services::health::health_client::HealthClient;
use oxia_rpc::client::ClientPool;
use oxia_rt::{JoinHandle, sleep, spawn, timeout};
use roble::FileFs;

use crate::error::NodeError;

#[cfg(test)]
#[path = "../test/maelstrom/serving.rs"]
mod tests;

/// How long a data server may take to answer, or to fail: far longer than any does.
const START_LIMIT: Duration = Duration::from_secs(60);

/// How many times a data server starts, each on new ports, while something else takes one of them
/// before the server has it: far more than a busy machine needs.
const START_ATTEMPTS: usize = 20;

/// A data server that serves.
#[derive(Debug)]
pub(crate) struct Serving {
    ctx: CancellationToken,
    /// The address of the port of the cluster.
    pub(crate) internal: String,
    /// The address of the port of the clients.
    pub(crate) public: String,
    ended: JoinHandle<Result<(), NodeError>>,
    /// What keeps the ports from the other nodes ([`free_address`]).
    _kept: [UdpSocket; 2],
}

impl Serving {
    /// Runs a data server with `config`, on ports of 127.0.0.1 that it picks, whose leaders reach
    /// their followers through `replication`, and waits until both ports answer.
    ///
    /// Any other socket of the machine may take a port between the pick and the server: it then
    /// starts again, on two new ones.
    ///
    /// # Errors
    ///
    /// Why the server fails to start: at once, unless a port was taken.
    pub(crate) async fn start<R: ReplicationProvider + 'static>(
        config: Config,
        replication: ReplicationProviderFactory<R>,
    ) -> Result<Self, NodeError> {
        Self::start_on(free_address, config, replication).await
    }

    /// As [`start`](Self::start), on the ports that `pick` gives: the internal one, then the public.
    async fn start_on<R: ReplicationProvider + 'static>(
        mut pick: impl FnMut() -> io::Result<(String, UdpSocket)>,
        config: Config,
        replication: ReplicationProviderFactory<R>,
    ) -> Result<Self, NodeError> {
        let mut attempts = 1;
        loop {
            let ports = [pick()?, pick()?];
            // A copy of the factory, whose servers have no TLS
            let started = Self::start_once(ports, config.clone(), replication.with_tls(None)).await;
            match started {
                Err(error) if attempts < START_ATTEMPTS && is_address_in_use(&error) => {
                    tracing::warn!(%error, "A port of the data server was taken: starting again");
                    attempts += 1;
                }
                started => return started,
            }
        }
    }

    /// Starts the server on `ports`, the internal one and the public one.
    async fn start_once<R: ReplicationProvider + 'static>(
        [(internal, internal_kept), (public, public_kept)]: [(String, UdpSocket); 2],
        mut config: Config,
        replication: ReplicationProviderFactory<R>,
    ) -> Result<Self, NodeError> {
        config.server.internal.bind_address.clone_from(&internal);
        config.server.public.bind_address.clone_from(&public);
        let ctx = CancellationToken::new();
        let mut server = DataServer::with_providers(ctx.clone(), config, FileFs, replication);
        let ended = spawn(async move {
            server.bootstrap().await.map_err(NodeError::Start)?;
            server.close().await.map_err(NodeError::Close)
        });
        let answer = async {
            while !(ended.is_finished() || answers(&internal).await && answers(&public).await) {
                sleep(Duration::from_millis(1)).await;
            }
        };
        let answered = timeout(START_LIMIT, answer).await;
        answered.map_err(|elapsed| io::Error::new(io::ErrorKind::TimedOut, elapsed))?;
        let serving = Serving {
            ctx,
            internal,
            public,
            ended,
            _kept: [internal_kept, public_kept],
        };
        if serving.ended.is_finished() {
            serving.close().await?;
            return Err(io::Error::other("the data server ended as it started").into());
        }
        Ok(serving)
    }

    /// Waits for the end of the server, which has none by itself but a panic, and goes on with it.
    ///
    /// # Panics
    ///
    /// With that of the server.
    pub(crate) async fn ended(&mut self) -> Result<(), NodeError> {
        (&mut self.ended)
            .await
            .expect("the data server doesn't panic")
    }

    /// Has the server end, and waits until it has closed.
    ///
    /// # Errors
    ///
    /// Why it failed as it closed.
    pub(crate) async fn close(mut self) -> Result<(), NodeError> {
        self.ctx.cancel();
        self.ended().await
    }
}

/// An address of 127.0.0.1 whose port no server has, for one that starts later, and what keeps the
/// port meanwhile from the nodes that start at once: the system may give it to another one too, and
/// their servers could then share it, as the slots of one do. Only one node can have the UDP port
/// of the same number. It keeps nothing else away: see [`Serving::start`].
fn free_address() -> io::Result<(String, UdpSocket)> {
    loop {
        let picked = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let address = picked.local_addr()?;
        if let Ok(kept) = UdpSocket::bind(address) {
            return Ok((address.to_string(), kept));
        }
    }
}

/// Whether `error` comes from an address that another socket has: found by the server as it checks
/// the port, or by its slots as they bind it.
fn is_address_in_use(error: &NodeError) -> bool {
    let mut cause: Option<&(dyn Error + 'static)> = Some(error);
    while let Some(error) = cause {
        let io = error.downcast_ref::<io::Error>();
        if io.is_some_and(|error| error.kind() == io::ErrorKind::AddrInUse) {
            return true;
        }
        cause = error.source();
    }
    false
}

/// Whether the server on `address` answers a health check.
async fn answers(address: &str) -> bool {
    let pool = ClientPool::new(None, None);
    let client = pool.client(address).expect("an address is a valid one");
    let mut request = Request::new(HealthCheckRequest::default());
    request.set_timeout(Duration::from_secs(1));
    HealthClient::new(client).check(request).await.is_ok()
}
