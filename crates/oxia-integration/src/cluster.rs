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

use std::cell::{Cell, RefCell};
use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::rc::Rc;

use compio_sim::machine::{self, Machine};
use compio_sim::process::{self, Process};
use oxia_dataserver::option::Options;
use oxia_dataserver::server::{Host, Server, StartError};
use oxia_rpc::sim_faults::GrpcFaults;
use oxia_rt::Runtime;
use roble::sim::SimFs;
use tokio::sync::oneshot;

use crate::logs::{LogEvent, Sink};
use crate::stall::{Match, Stall, StallFs};

#[cfg(test)]
#[path = "test/cluster.rs"]
mod tests;

const PUBLIC_PORT: u16 = 6648;

const INTERNAL_PORT: u16 = 6649;

/// A cluster of data servers in a simulation of compio-sim's, whose every
/// choice follows from its seed: the order of the tasks, the latencies of the
/// network, and what the servers draw. It is made, and used, in the body of a
/// simulated test ([`scenario`](crate::scenario) or [`test`](crate::test)).
///
/// Server `i` runs as a process of compio-sim on a machine of its own, with a
/// disk of its own, which keeps what the server wrote across its crashes: a
/// crash kills the process, which ends every task of the server and closes
/// its sockets at once, and loses what the disk hadn't synced, as a power loss
/// does. The servers and their clients reach each other over compio-sim's
/// network, which a test can partition, clog and slow down
/// (`compio_sim::net`) between the [`machine`](Self::machine)s.
pub struct Cluster {
    runtime: Runtime,
    cores: NonZeroUsize,
    servers: Vec<Slot>,
    /// Whether [`set_grpc_faults`](Self::set_grpc_faults) set the faults of
    /// the simulation, which the cluster turns off when it drops
    grpc_faults: Cell<bool>,
    logs: Rc<Sink>,
}

/// A server of the cluster: its machine, its disk, and its process while it
/// runs.
struct Slot {
    machine: Machine,
    fs: StallFs<SimFs>,
    running: RefCell<Option<Running>>,
}

/// The process of a server that runs, and what closes it.
struct Running {
    process: Process,
    close: oneshot::Sender<oneshot::Sender<()>>,
}

impl Cluster {
    /// A cluster of `servers` stopped servers of `cores` cores each, each on a
    /// machine of its own.
    ///
    /// # Panics
    ///
    /// Outside a simulation of compio-sim's.
    #[must_use]
    pub fn new(servers: usize, cores: NonZeroUsize) -> Cluster {
        let datacenter = machine::add_datacenter();
        let servers: Vec<Slot> = (0..servers)
            .map(|i| Slot {
                machine: machine::add(format!("server-{i}"), datacenter),
                fs: StallFs::new(SimFs::new()),
                running: RefCell::default(),
            })
            .collect();
        let logs = Sink::new(servers.iter().map(|slot| slot.machine).collect());
        Cluster {
            runtime: Runtime::compio(),
            cores,
            servers,
            grpc_faults: Cell::new(false),
            logs,
        }
    }

    /// The runtime of the test, which no crash of a server ends.
    #[must_use]
    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    /// How many servers the cluster has.
    #[must_use]
    pub fn len(&self) -> usize {
        self.servers.len()
    }

    /// Whether the cluster has no server.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.servers.is_empty()
    }

    /// The machine of server `i`, which compio-sim's network partitions, clogs
    /// and slows down.
    #[must_use]
    pub fn machine(&self, i: usize) -> Machine {
        self.servers[i].machine
    }

    /// The address of the machine of server `i`.
    #[must_use]
    pub fn ip(&self, i: usize) -> IpAddr {
        self.machine(i).ip()
    }

    /// The address of the public port of server `i`, which the clients call.
    #[must_use]
    pub fn public_address(&self, i: usize) -> String {
        SocketAddr::new(self.ip(i), PUBLIC_PORT).to_string()
    }

    /// The address of the internal port of server `i`, which the coordinator
    /// and the leaders call.
    #[must_use]
    pub fn internal_address(&self, i: usize) -> String {
        SocketAddr::new(self.ip(i), INTERNAL_PORT).to_string()
    }

    /// The disk of server `i`, which a test can make fail.
    #[must_use]
    pub fn fs(&self, i: usize) -> SimFs {
        self.servers[i].fs.inner().clone()
    }

    /// Holds the next operation of server `i`'s disk that `matcher` selects,
    /// and that no earlier stall holds, until [`Stall::release`]: a slow disk
    /// at a chosen place, which lets the test act while the server waits
    /// there. [`Stall::stalled`] tells when an operation reached it. The
    /// stall outlives a crash or a restart of the server, until an operation
    /// reaches it.
    #[must_use]
    pub fn stall(&self, i: usize, matcher: Match) -> Stall {
        self.servers[i].fs.stall(matcher)
    }

    /// What the servers logged since the cluster was made, in the order they
    /// logged it: the events of Oxia's crates, of every level, with their
    /// fields and the index of the server.
    #[must_use]
    pub fn logs(&self) -> Vec<LogEvent> {
        self.logs.events()
    }

    /// Whether server `i` runs.
    #[must_use]
    pub fn is_running(&self, i: usize) -> bool {
        self.servers[i].running.borrow().is_some()
    }

    /// Starts server `i` on what its disk holds, as a new process on its
    /// machine.
    ///
    /// # Errors
    ///
    /// As [`Server::start_on`], whose process then ends.
    ///
    /// # Panics
    ///
    /// If it runs already.
    pub async fn start(&self, i: usize) -> Result<(), StartError> {
        assert!(!self.is_running(i), "server {i} runs already");
        let slot = &self.servers[i];
        let (started, starting) = oneshot::channel();
        let (close, closing) = oneshot::channel::<oneshot::Sender<()>>();
        let main = Rc::new(Cell::new(Some((started, closing))));
        let host = Rc::new(SimHost {
            fs: slot.fs.clone(),
        });
        let options = self.options();
        // A process boots its main again only on a restart, which the cluster
        // doesn't do: a crashed server starts as a new process
        let process = process::Builder::new(format!("server-{i}"))
            .machine(slot.machine)
            .spawn(move || {
                let (main, host, options) = (main.take(), Rc::clone(&host), options.clone());
                async move {
                    let (started, closing) = main.expect("the cluster boots a process once");
                    match Server::start_on(&*host, options).await {
                        Ok(server) => {
                            let _ = started.send(Ok(()));
                            // Closed by [`Cluster::close`], or once the cluster is gone
                            let closed = closing.await;
                            server.close().await;
                            let _ = closed.map(|closed| closed.send(()));
                        }
                        Err(error) => {
                            let _ = started.send(Err(error));
                        }
                    }
                }
            });
        starting
            .await
            .expect("a server's process reports its start")?;
        *slot.running.borrow_mut() = Some(Running { process, close });
        Ok(())
    }

    /// Closes server `i` as its process would on a signal, if it runs.
    pub async fn close(&self, i: usize) {
        let running = self.servers[i].running.borrow_mut().take();
        if let Some(running) = running {
            let (closed, closing) = oneshot::channel();
            // Answered once the server closed, or at once if its process ended
            let _ = running.close.send(closed);
            let _ = closing.await;
            process::kill(running.process);
        }
    }

    /// Sets the faults of the gRPC calls of the simulation
    /// (`oxia_rpc::sim_faults`): those of its servers and of the
    /// clients of the test, until set again. They are a value of the
    /// simulation, so they end with it, and the cluster turns them off when it
    /// drops: no other simulation sees them.
    pub fn set_grpc_faults(&self, faults: GrpcFaults) {
        self.grpc_faults.set(true);
        compio_sim::buggify::force_value(GrpcFaults::SWITCH, faults);
    }

    /// Crashes the machine of server `i`: its tasks end where they are, its
    /// sockets close, and its disk keeps only what it synced.
    pub fn crash(&self, i: usize) {
        let slot = &self.servers[i];
        if let Some(running) = slot.running.borrow_mut().take() {
            process::kill(running.process);
        }
        slot.fs.inner().crash();
    }

    fn options(&self) -> Options {
        let mut options = Options::default();
        options.server.cores = self.cores.get();
        // Every address of its machine, as a server binds by default: a socket of
        // IPv6's that takes IPv4's clients too, where the system maps them
        options.server.public.bind_address = format!(":{PUBLIC_PORT}");
        options.server.internal.bind_address = format!(":{INTERNAL_PORT}");
        options.storage.database.dir = PathBuf::from("/oxia/db");
        options.storage.wal.dir = PathBuf::from("/oxia/wal");
        options
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        if self.grpc_faults.get() && compio_sim::is_simulation() {
            compio_sim::buggify::force_value(GrpcFaults::SWITCH, GrpcFaults::none());
        }
    }
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let running: Vec<_> = (0..self.len()).map(|i| self.is_running(i)).collect();
        f.debug_struct("Cluster")
            .field("running", &running)
            .finish_non_exhaustive()
    }
}

/// What a server of the cluster runs on, in its process: its disk, which
/// stalls where the test asks, and the runtime of the process. Its sockets are
/// those of [`Server::try_new`], which compio-sim simulates.
struct SimHost {
    fs: StallFs<SimFs>,
}

impl Host for SimHost {
    type Fs = StallFs<SimFs>;
    fn fs(&self) -> StallFs<SimFs> {
        self.fs.clone()
    }

    fn runtime(&self) -> Runtime {
        Runtime::compio()
    }
}
