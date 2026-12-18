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

use std::io;
use std::path::PathBuf;

use clap::Args;
use oxia_dataserver::option::Options;
use oxia_dataserver::server::Server;

#[derive(Debug, Args)]
#[command(
    about = "Start a data server",
    long_about = "Start an Oxia data server, which stores and serves the shards that the coordinator assigns to it.\nConfigure it with the flags, or with a configuration file passed with --sconfig.",
    after_help = "Examples:\n  # Start a data server with the default addresses and directories\n  oxia-rs server\n  # Start a data server from a configuration file\n  oxia-rs server --sconfig conf/dataserver.yaml"
)]
pub(crate) struct Cmd {
    /// server config file path
    #[arg(long)]
    sconfig: Option<PathBuf>,
    /// Public service bind address
    #[arg(short = 'p', long, default_value = "0.0.0.0:6648")]
    public_addr: String,
    /// Internal service bind address
    #[arg(short = 'i', long, default_value = "0.0.0.0:6649")]
    internal_addr: String,
    /// Directory for write-ahead-logs, different from --data-dir
    #[arg(long, default_value = "./data/wal")]
    wal_dir: PathBuf,
    /// Whether to sync data in write-ahead-log
    #[arg(long, default_value_t = true)]
    wal_sync_data: bool,
    /// Directory where to store data
    #[arg(long, default_value = "./data/db")]
    data_dir: PathBuf,
    /// Max size of the shared DB cache
    #[arg(long, default_value_t = 100)]
    db_cache_size_mb: i64,
    /// Enable pprof profiler (not supported: accepted for compatibility)
    #[arg(long)]
    profile: bool,
}

impl Cmd {
    pub(crate) fn exec(&self) -> io::Result<()> {
        let options = match &self.sconfig {
            Some(path) => Options::read(path).map_err(io::Error::other)?,
            None => self.options(),
        };
        let server = Server::new(options).map_err(io::Error::other)?;
        tracing::info!(
            public_port = server.public_port(),
            internal_port = server.internal_port(),
            "Started the data server"
        );
        wait_for_shutdown()?;
        tracing::info!("Shutting down the data server");
        server.close().map_err(io::Error::other)
    }

    fn options(&self) -> Options {
        let mut options = Options::default();
        options
            .server
            .public
            .bind_address
            .clone_from(&self.public_addr);
        options
            .server
            .internal
            .bind_address
            .clone_from(&self.internal_addr);
        options.storage.wal.dir.clone_from(&self.wal_dir);
        options.storage.wal.sync = Some(self.wal_sync_data);
        options.storage.database.dir.clone_from(&self.data_dir);
        options.storage.database.read_cache_size_mb = self.db_cache_size_mb;
        options
    }
}

/// Waits for SIGINT or SIGTERM, as Go's `WaitUntilSignal`.
fn wait_for_shutdown() -> io::Result<()> {
    compio::runtime::Runtime::new()?.block_on(async {
        let interrupt = std::pin::pin!(compio::signal::ctrl_c());
        let terminate = std::pin::pin!(compio::signal::unix::signal(libc::SIGTERM));
        let (mut interrupt, mut terminate) = (interrupt, terminate);
        std::future::poll_fn(|cx| {
            if let std::task::Poll::Ready(result) = interrupt.as_mut().poll(cx) {
                return std::task::Poll::Ready(result);
            }
            terminate.as_mut().poll(cx)
        })
        .await
    })
}
