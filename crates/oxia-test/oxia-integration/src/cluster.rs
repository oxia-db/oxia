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

use std::net::IpAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use compio_sim::fs::Disk;
use compio_sim::machine::{self, Machine};
use oxia_ds_config::Config;
use oxia_ds_server::DataServer;
use oxia_ds_server::error::DataServerError;
use oxia_ds_shard::transport::ReplicationProviderFactory;

use crate::fs::SimFileFs;
use crate::host::Host;

#[cfg(test)]
#[path = "test/cluster.rs"]
mod tests;

const PUBLIC_PORT: u16 = 6648;

const INTERNAL_PORT: u16 = 6649;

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
    /// The machine of each server, whose disk holds its files.
    servers: Vec<Host<DataServerError>>,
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
                let server = Host::new(format!("server-{i}"), datacenter);
                // The server's directories, there before it starts, as volumes
                // that a node mounts
                let disk = Disk::from_machine(server.machine);
                for dir in [DATABASE_DIR, WAL_DIR] {
                    disk.create_dir_all(dir)
                        .expect("a new disk makes a directory");
                }
                server
            })
            .collect();
        Cluster {
            cores,
            configure,
            servers,
        }
    }

    /// A cluster as [`new`](Self::new) makes, whose logs keep their entries for 10 s, and not for an hour: a member that
    /// was away for longer needs a snapshot, once the leader has filled a segment.
    ///
    /// # Panics
    ///
    /// Outside a simulation of compio-sim's.
    #[must_use]
    pub fn with_short_retention(servers: usize, cores: NonZeroUsize) -> Cluster {
        Cluster::with_config(servers, cores, |config| {
            config.storage.wal.retention = "10s".parse().expect("it is a duration");
        })
    }

    /// A cluster for the real [`Coordinators`](crate::Coordinators): `servers` stopped servers of one core each, whose
    /// logs have segments of 1 MiB, and not 64.
    ///
    /// The simulated disk copies a whole segment at each sync, so a scenario whose clients write all the time takes a
    /// tenth of the time, and of the memory. None of its values can be as large as a segment.
    ///
    /// # Panics
    ///
    /// Outside a simulation of compio-sim's.
    #[must_use]
    pub fn for_coordinators(servers: usize) -> Cluster {
        Cluster::with_config(servers, NonZeroUsize::MIN, |config| {
            config.storage.wal.segment_size = Some(1024 * 1024);
        })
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
        self.servers[i].address(PUBLIC_PORT)
    }

    /// The address of the internal port of server `i`, which the coordinator
    /// and the leaders call.
    #[must_use]
    pub fn internal_address(&self, i: usize) -> String {
        self.servers[i].address(INTERNAL_PORT)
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
        self.servers[i].is_running()
    }

    /// Starts server `i` on what its disk holds, as a new process on its
    /// machine, with a core for each data slot.
    ///
    /// # Errors
    ///
    /// As [`Lifecycle::bootstrap`](oxia_ds_server::Lifecycle::bootstrap), whose
    /// process then ends.
    ///
    /// # Panics
    ///
    /// If it runs already.
    pub async fn start(&self, i: usize) -> Result<(), DataServerError> {
        let config = self.config();
        let start = self.servers[i].start(self.cores, [PUBLIC_PORT, INTERNAL_PORT], |ctx| {
            let replication = ReplicationProviderFactory::default();
            let fs = SimFileFs {
                fails: Arc::clone(&self.servers[i].fails),
            };
            DataServer::with_providers(ctx, config, fs, replication)
        });
        start.await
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
        self.servers[i].close().await;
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
        self.servers[i].kill();
    }

    /// Has a slot of server `i` fail as it opens the next store, of a shard that is new to it. The other calls go
    /// on for seconds then, the changes of the shards with them. The server is to be [killed](Self::kill) before that,
    /// as a binary ends at once: this cuts them where they are.
    pub fn fail_a_slot(&self, i: usize) {
        self.servers[i].fails.store(true, Ordering::Relaxed);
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

impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let running: Vec<_> = (0..self.len()).map(|i| self.is_running(i)).collect();
        f.debug_struct("Cluster")
            .field("running", &running)
            .finish_non_exhaustive()
    }
}
