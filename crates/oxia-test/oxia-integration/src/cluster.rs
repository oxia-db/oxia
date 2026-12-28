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
use std::time::Duration;

use bytes::Bytes;
use compio_sim::fs::Disk;
use compio_sim::machine::{self, Machine};
use compio_sim::process::{self, Process};
use http::HeaderMap;
use oxia_ds_config::Config;
use oxia_ds_server::error::DataServerError;
use oxia_ds_server::{CancellationToken, DataServer, Lifecycle};
use oxia_ds_shard::replication::ReplicationProviderFactory;
use oxia_rpc::client::ClientPool;
use oxia_rt::{sleep, spawn, timeout};
use tokio::sync::oneshot;

use crate::fs::SimFileFs;

#[cfg(test)]
#[path = "test/cluster.rs"]
mod tests;

const PUBLIC_PORT: u16 = 6648;

const INTERNAL_PORT: u16 = 6649;

const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";

/// How long a server may take to answer, or to fail: far longer than any does.
const START_LIMIT: Duration = Duration::from_secs(600);

/// The directory of the databases of a server, on the disk of its machine.
pub const DATABASE_DIR: &str = "/oxia/db";

/// The directory of the WAL of a server, on the disk of its machine.
pub const WAL_DIR: &str = "/oxia/wal";

/// Where a server puts the files of the snapshots that it installs for `shard`, on
/// the disk of its machine, until it has them all: each in a directory of its own there.
#[must_use]
pub fn install_dir(shard: i64) -> PathBuf {
    format!("{DATABASE_DIR}/snapshots/shard-{shard}").into()
}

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
    cores: NonZeroUsize,
    configure: fn(&mut Config),
    servers: Vec<Slot>,
}

/// A server of the cluster: its machine, whose disk holds its files, and its
/// process while it runs.
struct Slot {
    machine: Machine,
    running: RefCell<Option<Running>>,
}

/// The process of a server that runs. Dropped, it has the server close.
struct Running {
    process: Process,
    ctx: CancellationToken,
    /// Resolves once the server has closed, whoever ended it, or its process has.
    closed: oneshot::Receiver<Result<(), DataServerError>>,
}

impl Drop for Running {
    fn drop(&mut self) {
        self.ctx.cancel();
    }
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
        Cluster::with_config(servers, cores, |_| {})
    }

    /// A cluster as [`new`](Self::new) makes, whose servers start with the
    /// configuration that `configure` changes from the defaults, e.g. a shorter
    /// retention of the WAL. The cluster sets the cores, the ports and the
    /// directories after it, as they make the server on its machine.
    ///
    /// # Panics
    ///
    /// Outside a simulation of compio-sim's.
    #[must_use]
    pub fn with_config(servers: usize, cores: NonZeroUsize, configure: fn(&mut Config)) -> Cluster {
        let datacenter = machine::add_datacenter();
        let servers = (0..servers)
            .map(|i| {
                let machine = machine::add(format!("server-{i}"), datacenter);
                // The server's directories, there before it starts, as volumes
                // that a node mounts
                let disk = Disk::from_machine(machine);
                for dir in [DATABASE_DIR, WAL_DIR] {
                    disk.create_dir_all(dir)
                        .expect("a new disk makes a directory");
                }
                Slot {
                    machine,
                    running: RefCell::default(),
                }
            })
            .collect();
        Cluster {
            cores,
            configure,
            servers,
        }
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

    /// The disk of the machine of server `i`, which holds the server's files
    /// and which a test can make fail, crash or slow down.
    #[must_use]
    pub fn disk(&self, i: usize) -> Disk {
        Disk::from_machine(self.machine(i))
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
    /// As [`Lifecycle::bootstrap`], whose process then ends.
    ///
    /// # Panics
    ///
    /// If it runs already.
    pub async fn start(&self, i: usize) -> Result<(), DataServerError> {
        assert!(!self.is_running(i), "server {i} runs already");
        let slot = &self.servers[i];
        let ctx = CancellationToken::new();
        let replication = ReplicationProviderFactory::default();
        let server = DataServer::with_providers(ctx.clone(), self.config(), SimFileFs, replication);
        let addresses = [self.public_address(i), self.internal_address(i)];
        let (starts, started) = oneshot::channel();
        let (closes, closed) = oneshot::channel();
        let main = Rc::new(Cell::new(Some((server, addresses, starts, closes))));
        // A process boots its main again only on a restart, which the cluster
        // doesn't do: a crashed server starts as a new process
        let process = process::Builder::new(format!("server-{i}"))
            // A core for each data slot
            .cores(self.cores.get())
            .machine(slot.machine)
            .spawn(move || {
                let main = main.take();
                async move {
                    let main = main.expect("the cluster boots a process once");
                    let (mut server, addresses, starts, closes) = main;
                    let serving = spawn(async move {
                        server.bootstrap().await?;
                        server.close().await
                    });
                    // From its own machine, which no partition of the network cuts from it
                    let answer = async {
                        while !(serving.is_finished() || serve(&addresses).await) {
                            sleep(Duration::from_millis(1)).await;
                        }
                    };
                    let answered = timeout(START_LIMIT, answer).await;
                    answered.expect("a server answers, or fails to start");
                    if !serving.is_finished() {
                        let _ = starts.send(());
                    }
                    let _ = closes.send(serving.await.expect("a server doesn't panic"));
                }
            });
        if started.await.is_err() {
            return closed
                .await
                .expect("a server's process says why it fails to start");
        }
        *slot.running.borrow_mut() = Some(Running {
            process,
            ctx,
            closed,
        });
        Ok(())
    }

    /// Starts every server, as [`start`](Self::start) does.
    ///
    /// # Errors
    ///
    /// As [`start`](Self::start), for the first server that fails to start.
    pub async fn start_all(&self) -> Result<(), DataServerError> {
        for i in 0..self.len() {
            self.start(i).await?;
        }
        Ok(())
    }

    /// Closes server `i` as its process would on a signal, if it runs.
    pub async fn close(&self, i: usize) {
        let running = self.servers[i].running.borrow_mut().take();
        if let Some(mut running) = running {
            running.ctx.cancel();
            // At once if its process ended
            let _ = (&mut running.closed).await;
            process::kill(running.process);
        }
    }

    /// Closes every server that runs, then starts every server again, as a
    /// rolling restart would all at once: each comes back on what its disk
    /// holds, with nothing cached.
    ///
    /// # Errors
    ///
    /// As [`start`](Self::start), for the first server that fails to start.
    pub async fn restart_all(&self) -> Result<(), DataServerError> {
        for i in 0..self.len() {
            self.close(i).await;
        }
        self.start_all().await
    }

    /// Crashes the machine of server `i`: its tasks end where they are, its
    /// sockets close, and its disk loses power: what it didn't sync is lost,
    /// kept or torn, as the seed decides.
    pub fn crash(&self, i: usize) {
        self.kill(i);
        self.disk(i).power_loss();
    }

    /// Kills the process of server `i`, as `kill -9` would: its tasks end where
    /// they are and its sockets close, and its disk keeps everything that it
    /// wrote, synced or not, as the page cache of a machine that stays up does.
    pub fn kill(&self, i: usize) {
        if let Some(running) = self.servers[i].running.borrow_mut().take() {
            process::kill(running.process);
        }
    }

    fn config(&self) -> Config {
        let mut config = Config::default();
        (self.configure)(&mut config);
        config.server.cores = self.cores.get();
        // Every address of its machine, as a server binds by default: a socket of
        // IPv6's that takes IPv4's clients too, where the system maps them
        config.server.public.bind_address = format!(":{PUBLIC_PORT}");
        config.server.internal.bind_address = format!(":{INTERNAL_PORT}");
        config.storage.database.dir = PathBuf::from(DATABASE_DIR);
        config.storage.wal.dir = PathBuf::from(WAL_DIR);
        // They are the process's, which has every server of the simulation
        config.observability.metric.enabled = Some(false);
        config
    }
}

/// Whether the servers on `addresses` answer a health check.
async fn serve(addresses: &[String]) -> bool {
    let pool = ClientPool::new(None, None);
    let timeout = Some(Duration::from_secs(1));
    for address in addresses {
        let client = pool.client(address).expect("an address is a valid one");
        let checked = client.invoke(HEALTH_CHECK, Bytes::new(), HeaderMap::new(), timeout);
        if checked.await.is_err() {
            return false;
        }
    }
    true
}

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let running: Vec<_> = (0..self.len()).map(|i| self.is_running(i)).collect();
        f.debug_struct("Cluster")
            .field("running", &running)
            .finish_non_exhaustive()
    }
}
