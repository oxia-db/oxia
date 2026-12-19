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

use std::cell::RefCell;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::rc::Rc;

use oxia_common::rpc::connection::Dialer;
use oxia_common::rpc::grpc_server;
use oxia_dataserver::option::Options;
use oxia_dataserver::server::{Host, HostedServer, Server, StartError};
use oxia_runtime::{Node, Runtime, Simulation};
use roble::sim::SimFs;

use super::network::{Network, SimListener};

#[cfg(test)]
mod tests;

const PUBLIC_PORT: u16 = 6648;

const INTERNAL_PORT: u16 = 6649;

/// A cluster of data servers in one [`Simulation`], whose every choice follows
/// from its seed: the order of the tasks, the latencies of the network, and
/// what the servers draw.
///
/// Server `i` runs on a machine of its own, at `10.0.0.<i + 1>`, with a disk of
/// its own, which keeps what the server wrote across its crashes: a crash ends
/// every task of the server at once, and loses what the disk hadn't synced, as
/// a power loss does. The servers start with [`start`](Self::start), which a
/// test runs in [`block_on`](Self::block_on), as everything it awaits.
pub struct Cluster {
    simulation: Simulation,
    runtime: Runtime,
    network: Network,
    cores: NonZeroUsize,
    machines: RefCell<Vec<Machine>>,
}

struct Machine {
    fs: SimFs,
    node: Option<Rc<Node>>,
    server: Option<HostedServer>,
}

impl Cluster {
    /// A cluster of `servers` stopped servers of `cores` cores each, whose
    /// simulation runs from `seed`.
    #[must_use]
    pub fn new(seed: u64, servers: usize, cores: NonZeroUsize) -> Cluster {
        let simulation = Simulation::new(seed);
        let runtime = simulation.runtime();
        let network = Network::new(simulation.runtime());
        let machines = (0..servers)
            .map(|_| Machine {
                fs: SimFs::new(),
                node: None,
                server: None,
            })
            .collect();
        Cluster {
            simulation,
            runtime,
            network,
            cores,
            machines: RefCell::new(machines),
        }
    }

    /// Runs the simulation until `future` finishes, as
    /// [`Simulation::block_on`].
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.simulation.block_on(future)
    }

    /// The runtime of the test, which no crash of a server ends.
    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    /// The network of the servers.
    pub fn network(&self) -> &Network {
        &self.network
    }

    /// How many servers the cluster has.
    pub fn len(&self) -> usize {
        self.machines.borrow().len()
    }

    /// Whether the cluster has no server.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The address of the machine of server `i`.
    pub fn ip(&self, i: usize) -> IpAddr {
        let last = u8::try_from(i + 1).expect("at most 255 servers");
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, last))
    }

    /// The address of the public port of server `i`, which the clients call.
    pub fn public_address(&self, i: usize) -> String {
        SocketAddr::new(self.ip(i), PUBLIC_PORT).to_string()
    }

    /// The address of the internal port of server `i`, which the coordinator
    /// and the leaders call.
    pub fn internal_address(&self, i: usize) -> String {
        SocketAddr::new(self.ip(i), INTERNAL_PORT).to_string()
    }

    /// The disk of server `i`, which a test can make fail.
    pub fn fs(&self, i: usize) -> SimFs {
        self.machines.borrow()[i].fs.clone()
    }

    /// Whether server `i` runs.
    pub fn is_running(&self, i: usize) -> bool {
        self.machines.borrow()[i].server.is_some()
    }

    /// Starts server `i` on what its disk holds, on a machine that runs
    /// nothing else.
    ///
    /// # Errors
    ///
    /// As [`Server::start_on`].
    ///
    /// # Panics
    ///
    /// If it runs already.
    pub async fn start(&self, i: usize) -> Result<(), StartError> {
        assert!(!self.is_running(i), "server {i} runs already");
        let node = Rc::new(self.simulation.node());
        self.machines.borrow_mut()[i].node = Some(Rc::clone(&node));
        let host = SimHost {
            network: self.network.clone(),
            ip: self.ip(i),
            fs: self.fs(i),
            node: Rc::clone(&node),
        };
        let server = Server::start_on(&host, self.options(i)).await?;
        self.machines.borrow_mut()[i].server = Some(server);
        Ok(())
    }

    /// Closes server `i` as its process would on a signal, if it runs.
    pub async fn close(&self, i: usize) {
        let server = self.machines.borrow_mut()[i].server.take();
        if let Some(server) = server {
            server.close().await;
        }
        self.machines.borrow_mut()[i].node = None;
    }

    /// Crashes the machine of server `i`: its tasks end where they are, and its
    /// disk keeps only what it synced.
    pub fn crash(&self, i: usize) {
        let mut machines = self.machines.borrow_mut();
        let machine = &mut machines[i];
        if let Some(node) = machine.node.take() {
            node.crash();
        }
        drop(machine.server.take());
        machine.fs.crash();
    }

    fn options(&self, i: usize) -> Options {
        let mut options = Options::default();
        options.server.cores = self.cores.get();
        options.server.public.bind_address = self.public_address(i);
        options.server.internal.bind_address = self.internal_address(i);
        options.storage.database.dir = PathBuf::from("/oxia/db");
        options.storage.wal.dir = PathBuf::from("/oxia/wal");
        options
    }
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let running: Vec<_> = (0..self.len()).map(|i| self.is_running(i)).collect();
        f.debug_struct("Cluster")
            .field("now", &self.simulation.now())
            .field("running", &running)
            .finish_non_exhaustive()
    }
}

struct SimHost {
    network: Network,
    ip: IpAddr,
    fs: SimFs,
    node: Rc<Node>,
}

impl Host for SimHost {
    type Fs = SimFs;
    type Listener = SimListener;

    fn fs(&self) -> SimFs {
        self.fs.clone()
    }

    fn dialer(&self) -> Rc<dyn Dialer> {
        self.network.dialer(self.ip)
    }

    fn bind(
        &self,
        name: &str,
        bind_address: &str,
        count: NonZeroUsize,
    ) -> Result<Vec<SimListener>, grpc_server::StartError> {
        let address = bind_address
            .parse()
            .expect("a cluster binds addresses of its own");
        let bound = self.network.bind(address, count);
        bound.map_err(|source| grpc_server::StartError {
            name: name.to_owned(),
            bind_address: bind_address.to_owned(),
            source,
        })
    }

    fn runtime(&self) -> Runtime {
        self.node.runtime()
    }
}
