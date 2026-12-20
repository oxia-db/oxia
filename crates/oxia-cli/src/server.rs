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

use std::io::{self, Write};
use std::path::PathBuf;
use std::time::Duration;
use std::{fs, thread};

use clap::Args;
use oxia_dataserver::option::Options;
use oxia_dataserver::server::Server;
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::iterator::Signals;
use tokio::sync::watch;

use crate::common::banner::{self, Field};
use crate::common::version::{self, Info};

#[derive(Debug, Args)]
#[command(
    about = "Start a data server",
    long_about = "Start an Oxia data server, which stores and serves the shards that the coordinator assigns to it.\nConfigure it with the flags, or with a configuration file passed with --sconfig, which the data server\nreloads when it changes.",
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
    /// Metrics service bind address
    #[arg(short = 'm', long, default_value = "0.0.0.0:8080")]
    metrics_addr: String,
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
    /// Runs the data server until SIGINT or SIGTERM, once it has printed its
    /// banner to the output that `banner` opens, if any.
    pub(crate) fn exec<W: Write>(&self, banner: Option<impl FnOnce() -> W>) -> io::Result<()> {
        let options = match &self.sconfig {
            Some(path) => Options::read(path).map_err(io::Error::other)?,
            None => {
                // Checked before the banner, as Go does
                let mut options = self.options();
                options.fill_defaults();
                options.validate().map_err(io::Error::other)?;
                options
            }
        };
        if let Some(out) = banner {
            print_banner(&mut out(), &options);
        }
        let (publish, options_watch) = watch::channel(options);
        if let Some(path) = &self.sconfig {
            watch_config(path.clone(), publish)?;
        }
        let signals = catch_signals()?;
        version::register_metric(&Info::current());
        let server = Server::try_new_with_options_watch(options_watch).map_err(io::Error::other)?;
        tracing::info!(
            public_port = server.public_port(),
            internal_port = server.internal_port(),
            "Started the data server"
        );
        // A signal while it closes is caught too, and ignored, as Go's
        // NotifyContext until the process returns
        let _ = signals.recv();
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
        options
            .observability
            .metric
            .bind_address
            .clone_from(&self.metrics_addr);
        options.storage.wal.dir.clone_from(&self.wal_dir);
        options.storage.wal.sync = Some(self.wal_sync_data);
        options.storage.database.dir.clone_from(&self.data_dir);
        options.storage.database.read_cache_size_mb = self.db_cache_size_mb;
        options
    }
}

fn print_banner(out: &mut impl Write, options: &Options) {
    let fields = vec![
        Field::new("Component", "DATASERVER"),
        banner::instance_id_field(&options.storage.database.dir),
        Field::new("Public Endpoint", &options.server.public.bind_address),
        Field::new("Internal Endpoint", &options.server.internal.bind_address),
        banner::metrics_field(&options.observability.metric),
        banner::pprof_field(),
        Field::new("WAL Dir", options.storage.wal.dir.display().to_string()),
        Field::new(
            "Data Dir",
            options.storage.database.dir.display().to_string(),
        ),
    ];
    banner::print(out, Info::current().version, fields);
}

/// How often the configuration file is read for its changes.
const CONFIG_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Publishes the options of the configuration file at `path` each time it
/// changes, as Go's watch of the file, on a thread of its own, until no one
/// watches them: the options that fail to parse are left out, with a warning.
/// Go is told of the changes of the file; the thread reads it every
/// [`CONFIG_POLL_INTERVAL`] instead, for the changes of its content.
fn watch_config(path: PathBuf, publish: watch::Sender<Options>) -> io::Result<()> {
    let mut content = fs::read(&path).ok();
    thread::Builder::new()
        .name("oxia-sconfig".to_owned())
        .spawn(move || {
            while !publish.is_closed() {
                thread::sleep(CONFIG_POLL_INTERVAL);
                let read = fs::read(&path).ok();
                if read == content {
                    continue;
                }
                content = read;
                let current = match Options::read(&path) {
                    Ok(current) => current,
                    Err(err) => {
                        tracing::warn!(%err, "parse updated configuration file failed");
                        continue;
                    }
                };
                let previous = publish.borrow().clone();
                tracing::info!(?previous, ?current, "configuration file has changed.");
                publish.send_replace(current);
            }
        })?;
    Ok(())
}

/// Catches SIGINT and SIGTERM from now until the process exits, on a thread
/// of its own: each one sends on the returned channel. The handlers are
/// installed before it returns, and only write to a pipe, which is safe
/// whatever the thread that the signal interrupts is doing.
pub(crate) fn catch_signals() -> io::Result<std::sync::mpsc::Receiver<()>> {
    let mut caught = Signals::new([SIGINT, SIGTERM])?;
    let (sender, signals) = std::sync::mpsc::channel();
    thread::Builder::new()
        .name("oxia-signals".to_owned())
        .spawn(move || {
            for _ in caught.forever() {
                let _ = sender.send(());
            }
        })?;
    Ok(signals)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_watch_config_publishes_the_changes_of_the_config_file() {
        let dir = std::env::temp_dir().join(format!("oxia-rs-sconfig-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("dataserver.yaml");
        let level = |level: &str| format!("observability:\n  log:\n    level: {level}\n");
        fs::write(&path, level("info")).unwrap();
        let (publish, mut options) = watch::channel(Options::read(&path).unwrap());
        watch_config(path.clone(), publish).unwrap();

        replace(&path, "server: [");
        thread::sleep(CONFIG_POLL_INTERVAL * 2);
        assert!(!options.has_changed().unwrap());
        replace(&path, &level("debug"));
        let changed = (0..100).any(|_| {
            thread::sleep(CONFIG_POLL_INTERVAL / 10);
            options.has_changed().unwrap()
        });
        assert!(changed);
        let current = options.borrow_and_update().clone();
        assert_eq!(current.observability.log.level, "debug");
        thread::sleep(CONFIG_POLL_INTERVAL * 2);
        assert!(!options.has_changed().unwrap());
        drop(options);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn test_catch_signals_keeps_the_signals_caught_during_the_start() {
        use rustix::process::{Signal, getpid, kill_process};

        let signals = catch_signals().unwrap();
        for signal in [Signal::TERM, Signal::INT].repeat(50) {
            kill_process(getpid(), signal).unwrap();
            signals.recv_timeout(Duration::from_secs(10)).unwrap();
        }
        assert!(signals.try_recv().is_err());
    }

    /// Replaces the file at `path` with `content` at once, as a rename, so that
    /// the watch never reads it truncated.
    fn replace(path: &std::path::Path, content: &str) {
        let written = path.with_extension("tmp");
        fs::write(&written, content).unwrap();
        fs::rename(&written, path).unwrap();
    }
}
