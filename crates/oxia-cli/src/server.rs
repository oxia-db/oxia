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

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use clap::{ArgAction, Args};
use oxia_banner::Banner;
use oxia_config::Duration as DurationFlag;
use oxia_ctl::manifest::read_instance_id;
use oxia_file::watch_file;
use oxia_logging::reconfigure_logger;
use oxia_server::config::Config;
use oxia_server::error::DataServerError;
use oxia_server::{CancellationToken, DataServer, Lifecycle};
use oxia_signal::notify_context;
use oxia_tls::TlsOptions;
use roble::FileFs;

use crate::common::tls_version::parse_tls_version;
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
    #[arg(long, default_value_t = true, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    wal_sync_data: bool,
    /// Retention time for the entries in the write-ahead-log
    #[arg(long, default_value = "1h")]
    wal_retention_time: DurationFlag,
    /// Memory in MB that the write-ahead-logs cache their entries in
    #[arg(long, default_value_t = 256)]
    wal_cache_size_mb: i64,
    /// Retention time for the db notifications to clients
    #[arg(long, default_value = "1h")]
    notifications_retention_time: DurationFlag,
    /// Directory where to store data
    #[arg(long, default_value = "./data/db")]
    data_dir: PathBuf,
    /// Max size of the shared DB cache
    #[arg(long, default_value_t = 100)]
    db_cache_size_mb: i64,
    /// Number of cores that serve the shards. 0 for as many as the CPUs that the process may use
    #[arg(long, default_value_t = 0)]
    cores: usize,
    /// Authentication provider name. supported: oidc
    #[arg(long, default_value = "")]
    auth_provider_name: String,
    // Not a doc comment, where rustdoc wants the URL to be a link
    #[arg(
        long,
        default_value = "",
        help = r#"Authentication provider params, in JSON, such as {"issuers":{"https://issuer1.com":{"allowedAudiences":"aud1,aud2","userNameClaim":"sub","staticKeyFile":"/path/to/key.pem"}}}"#
    )]
    auth_provider_params: String,
    /// Tls certificate file
    #[arg(long, default_value = "")]
    tls_cert_file: String,
    /// Tls key file
    #[arg(long, default_value = "")]
    tls_key_file: String,
    /// Tls minimum version
    #[arg(long, default_value_t = 0, value_parser = parse_tls_version)]
    tls_min_version: u16,
    /// Tls maximum version
    #[arg(long, default_value_t = 0, value_parser = parse_tls_version)]
    tls_max_version: u16,
    /// Tls trusted ca file
    #[arg(long, default_value = "")]
    tls_trusted_ca_file: String,
    /// Tls insecure skip verify
    #[arg(long, default_value_t = false, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    tls_insecure_skip_verify: bool,
    /// Tls client auth
    #[arg(long, default_value_t = false, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    tls_client_auth: bool,
    /// Internal server tls certificate file
    #[arg(long, default_value = "")]
    internal_tls_cert_file: String,
    /// Internal server tls key file
    #[arg(long, default_value = "")]
    internal_tls_key_file: String,
    /// Internal server tls minimum version
    #[arg(long, default_value_t = 0, value_parser = parse_tls_version)]
    internal_tls_min_version: u16,
    /// Internal server tls maximum version
    #[arg(long, default_value_t = 0, value_parser = parse_tls_version)]
    internal_tls_max_version: u16,
    /// Internal server tls trusted ca file
    #[arg(long, default_value = "")]
    internal_tls_trusted_ca_file: String,
    /// Internal server tls insecure skip verify
    #[arg(long, default_value_t = false, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    internal_tls_insecure_skip_verify: bool,
    /// Internal server tls client auth
    #[arg(long, default_value_t = false, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    internal_tls_client_auth: bool,
    /// Peer tls certificate file
    #[arg(long, default_value = "")]
    peer_tls_cert_file: String,
    /// Peer tls key file
    #[arg(long, default_value = "")]
    peer_tls_key_file: String,
    /// Peer tls minimum version
    #[arg(long, default_value_t = 0, value_parser = parse_tls_version)]
    peer_tls_min_version: u16,
    /// Peer tls maximum version
    #[arg(long, default_value_t = 0, value_parser = parse_tls_version)]
    peer_tls_max_version: u16,
    /// Peer tls trusted ca file
    #[arg(long, default_value = "")]
    peer_tls_trusted_ca_file: String,
    /// Peer tls insecure skip verify
    #[arg(long, default_value_t = false, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    peer_tls_insecure_skip_verify: bool,
    /// Peer tls server name
    #[arg(long, default_value = "")]
    peer_tls_server_name: String,
}

impl Cmd {
    /// Runs the data server until SIGINT or SIGTERM, once it has printed its
    /// banner to `out`, if any.
    pub(crate) async fn exec(&self, out: Option<&mut impl Write>) -> io::Result<()> {
        // Before the configuration, for the changes that come once it is read
        let content = self.sconfig.as_ref().and_then(|path| fs::read(path).ok());
        // Checked before the banner, as Go does
        let flags = self.flags();
        let config = match &self.sconfig {
            Some(path) => Config::read(path, flags.clone()),
            None => flags.clone().complete(),
        };
        let config = config.map_err(io::Error::other)?;
        if let Some(out) = out {
            let banner = banner(&config).await;
            // As in Go, a banner that can't be written doesn't stop the server
            let _ = write!(out, "{banner}");
        }
        let signalled = notify_context()?;
        version::register_metric(&Info::current());
        let ctx = signalled.child_token();
        let mut previous = config.clone();
        let started = DataServer::new(ctx.clone(), config).bootstrap().await;
        // A signal that comes during the start ends the process as one that comes after it
        if let Err(DataServerError::Cancelled) = started {
            return Ok(());
        }
        let server = started.map_err(io::Error::other)?;
        tracing::info!(
            public_port = server.public_port(),
            internal_port = server.internal_port(),
            "Started the data server"
        );
        if let Some(path) = &self.sconfig {
            // As Go's `backgroundHandleConfChange`, all that applies while the server runs
            let apply = |current: Config| {
                tracing::info!(?previous, ?current, "configuration file has changed.");
                let log = &current.observability.log;
                if reconfigure_logger(log) {
                    tracing::info!(options = ?log, "reconfigured log options");
                }
                previous = current;
            };
            watch_config(&ctx, path, &flags, content, apply).await;
        }
        ctx.cancelled().await;
        // A server that fails cancels it too, and its close says why
        if signalled.is_cancelled() {
            tracing::info!("Shutting down the data server");
        }
        server.close().await.map_err(io::Error::other)
    }

    /// The configuration of the flags, which a file goes over.
    fn flags(&self) -> Config {
        let mut config = Config::default();
        config
            .server
            .public
            .bind_address
            .clone_from(&self.public_addr);
        config
            .server
            .internal
            .bind_address
            .clone_from(&self.internal_addr);
        config
            .observability
            .metric
            .bind_address
            .clone_from(&self.metrics_addr);
        config.storage.wal.dir.clone_from(&self.wal_dir);
        config.storage.wal.sync = Some(self.wal_sync_data);
        config.storage.wal.retention = self.wal_retention_time;
        config.storage.wal.cache_size_mb = self.wal_cache_size_mb;
        config.storage.notification.retention = self.notifications_retention_time;
        config.storage.database.dir.clone_from(&self.data_dir);
        config.storage.database.read_cache_size_mb = self.db_cache_size_mb;
        config.server.cores = self.cores;
        let auth = &mut config.server.public.auth;
        auth.provider.clone_from(&self.auth_provider_name);
        auth.provider_params.clone_from(&self.auth_provider_params);
        config.server.public.tls = TlsOptions {
            cert_file: self.tls_cert_file.clone(),
            key_file: self.tls_key_file.clone(),
            min_version: self.tls_min_version,
            max_version: self.tls_max_version,
            trusted_ca_file: self.tls_trusted_ca_file.clone(),
            insecure_skip_verify: self.tls_insecure_skip_verify,
            client_auth: self.tls_client_auth,
            ..TlsOptions::default()
        };
        config.server.internal.tls = TlsOptions {
            cert_file: self.internal_tls_cert_file.clone(),
            key_file: self.internal_tls_key_file.clone(),
            min_version: self.internal_tls_min_version,
            max_version: self.internal_tls_max_version,
            trusted_ca_file: self.internal_tls_trusted_ca_file.clone(),
            insecure_skip_verify: self.internal_tls_insecure_skip_verify,
            client_auth: self.internal_tls_client_auth,
            ..TlsOptions::default()
        };
        config.replication.tls = TlsOptions {
            cert_file: self.peer_tls_cert_file.clone(),
            key_file: self.peer_tls_key_file.clone(),
            min_version: self.peer_tls_min_version,
            max_version: self.peer_tls_max_version,
            trusted_ca_file: self.peer_tls_trusted_ca_file.clone(),
            insecure_skip_verify: self.peer_tls_insecure_skip_verify,
            server_name: self.peer_tls_server_name.clone(),
            ..TlsOptions::default()
        };
        config
    }
}

async fn banner(config: &Config) -> Banner {
    let (server, storage) = (&config.server, &config.storage);
    Banner::new("DATASERVER", Info::current().version)
        .field("InstanceID", instance_id(&storage.database.dir).await)
        .field("Public Endpoint", &server.public.bind_address)
        .field("Internal Endpoint", &server.internal.bind_address)
        .metrics(&config.observability.metric)
        .pprof()
        .field("WAL Dir", storage.wal.dir.display())
        .field("Data Dir", storage.database.dir.display())
}

/// The instance of the cluster that the data server in `data_dir` is bound to, as
/// the banner shows it.
async fn instance_id(data_dir: &Path) -> String {
    match read_instance_id(&FileFs, data_dir).await {
        Ok(Some(instance_id)) => instance_id,
        Ok(None) => "unassigned".to_owned(),
        Err(_) => "unknown".to_owned(),
    }
}

/// Has `apply` take the configuration of the file at `path`, over the `flags`, each
/// time that its content changes, first from `content`, until `ctx` is
/// cancelled, as Go's watch of the file. A configuration that is refused is
/// left out, with a warning, and so are all of them if the file can't be
/// watched, as in Go: the server goes on with the one that it has.
async fn watch_config(
    ctx: &CancellationToken,
    path: &Path,
    flags: &Config,
    mut content: Option<Vec<u8>>,
    mut apply: impl FnMut(Config),
) {
    let mut changes = match watch_file(ctx.clone(), path) {
        Ok(changes) => changes,
        Err(error) => {
            tracing::warn!(%error, "The changes of the configuration file won't be applied");
            return;
        }
    };
    while let Some(()) = changes.next().await {
        let read = fs::read(path).ok();
        if read == content {
            continue;
        }
        let current = Config::read(path, flags.clone());
        if fs::read(path).ok() != read {
            // Written meanwhile, it may have been read by halves: it has changed again
            continue;
        }
        content = read;
        match current {
            Ok(current) => apply(current),
            Err(err) => tracing::warn!(%err, "parse updated configuration file failed"),
        }
    }
}

#[cfg(test)]
#[path = "test/server.rs"]
mod tests;
