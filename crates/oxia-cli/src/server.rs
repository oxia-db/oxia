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

use std::future::poll_fn;
use std::io::{self, Write};
use std::path::PathBuf;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;
use std::{fs, thread};

use clap::{ArgAction, Args};
use oxia_config::Duration as DurationFlag;
use oxia_dataserver::error::OptionsError;
use oxia_dataserver::option::Options;
use oxia_dataserver::server::Server;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_rt::Runtime;
use oxia_tls::TlsOptions;
use oxia_yaml as codec;
use roble::Fs;
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::iterator::Signals;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::sync::watch;

use crate::common::banner::{self, Field};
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
    /// banner to the output that `banner` opens, if any.
    pub(crate) fn exec<W: Write>(&self, banner: Option<impl FnOnce() -> W>) -> io::Result<()> {
        // Checked before the banner, as Go does
        let options = self.options().map_err(io::Error::other)?;
        if let Some(out) = banner {
            print_banner(&mut out(), &options);
        }
        let (publish, options_watch) = watch::channel(options.clone());
        if let Some(path) = &self.sconfig {
            watch_config(path.clone(), publish)?;
        }
        let signals = catch_signals()?;
        version::register_metric(&Info::current());
        Runtime::block_on_compio(|_| run(options, options_watch, signals))?
    }

    /// The options of the flags and of the configuration file, which Go reads
    /// over those of the flags: a flag counts where the file has no value.
    fn options(&self) -> Result<Options, OptionsError> {
        let mut options = self.flags();
        if let Some(path) = &self.sconfig {
            let flags = std::mem::replace(&mut options, codec::read_yaml(path)?);
            fill_from_flags(&mut options, flags);
        }
        options.fill_defaults();
        options.validate()?;
        Ok(options)
    }

    fn flags(&self) -> Options {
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
        options.storage.wal.retention = self.wal_retention_time;
        options.storage.wal.cache_size_mb = self.wal_cache_size_mb;
        options.storage.notification.retention = self.notifications_retention_time;
        options.storage.database.dir.clone_from(&self.data_dir);
        options.storage.database.read_cache_size_mb = self.db_cache_size_mb;
        options.server.cores = self.cores;
        let auth = &mut options.server.public.auth;
        auth.provider.clone_from(&self.auth_provider_name);
        auth.provider_params.clone_from(&self.auth_provider_params);
        options.server.public.tls = TlsOptions {
            cert_file: self.tls_cert_file.clone(),
            key_file: self.tls_key_file.clone(),
            min_version: self.tls_min_version,
            max_version: self.tls_max_version,
            trusted_ca_file: self.tls_trusted_ca_file.clone(),
            insecure_skip_verify: self.tls_insecure_skip_verify,
            client_auth: self.tls_client_auth,
            ..TlsOptions::default()
        };
        options.server.internal.tls = TlsOptions {
            cert_file: self.internal_tls_cert_file.clone(),
            key_file: self.internal_tls_key_file.clone(),
            min_version: self.internal_tls_min_version,
            max_version: self.internal_tls_max_version,
            trusted_ca_file: self.internal_tls_trusted_ca_file.clone(),
            insecure_skip_verify: self.internal_tls_insecure_skip_verify,
            client_auth: self.internal_tls_client_auth,
            ..TlsOptions::default()
        };
        options.replication.tls = TlsOptions {
            cert_file: self.peer_tls_cert_file.clone(),
            key_file: self.peer_tls_key_file.clone(),
            min_version: self.peer_tls_min_version,
            max_version: self.peer_tls_max_version,
            trusted_ca_file: self.peer_tls_trusted_ca_file.clone(),
            insecure_skip_verify: self.peer_tls_insecure_skip_verify,
            server_name: self.peer_tls_server_name.clone(),
            ..TlsOptions::default()
        };
        options
    }
}

/// Gives `options`, which a configuration file set, the values of `flags` that
/// the file left out. As for the defaults of the options, those are its zero
/// values: a flag wins over a `false` of the file too, where Go keeps the
/// `false`.
fn fill_from_flags(options: &mut Options, flags: Options) {
    let (public, internal) = (&mut options.server.public, &mut options.server.internal);
    fill(&mut public.bind_address, flags.server.public.bind_address);
    let auth = flags.server.public.auth;
    fill(&mut public.auth.provider, auth.provider);
    fill(&mut public.auth.provider_params, auth.provider_params);
    fill_tls(&mut public.tls, flags.server.public.tls);
    fill(
        &mut internal.bind_address,
        flags.server.internal.bind_address,
    );
    fill_tls(&mut internal.tls, flags.server.internal.tls);
    fill(&mut options.server.cores, flags.server.cores);
    fill_tls(&mut options.replication.tls, flags.replication.tls);
    let (wal, database) = (&mut options.storage.wal, &mut options.storage.database);
    fill(&mut wal.dir, flags.storage.wal.dir);
    fill(&mut wal.sync, flags.storage.wal.sync);
    fill(&mut wal.retention, flags.storage.wal.retention);
    fill(&mut wal.cache_size_mb, flags.storage.wal.cache_size_mb);
    fill(&mut database.dir, flags.storage.database.dir);
    fill(
        &mut database.read_cache_size_mb,
        flags.storage.database.read_cache_size_mb,
    );
    fill(
        &mut options.storage.notification.retention,
        flags.storage.notification.retention,
    );
    fill(
        &mut options.observability.metric.bind_address,
        flags.observability.metric.bind_address,
    );
}

fn fill_tls(options: &mut TlsOptions, flags: TlsOptions) {
    fill(&mut options.cert_file, flags.cert_file);
    fill(&mut options.key_file, flags.key_file);
    fill(&mut options.min_version, flags.min_version);
    fill(&mut options.max_version, flags.max_version);
    fill(&mut options.trusted_ca_file, flags.trusted_ca_file);
    fill(
        &mut options.insecure_skip_verify,
        flags.insecure_skip_verify,
    );
    fill(&mut options.server_name, flags.server_name);
    fill(&mut options.client_auth, flags.client_auth);
}

fn fill<T: Default + PartialEq>(option: &mut T, flag: T) {
    if *option == T::default() {
        *option = flag;
    }
}

fn print_banner(out: &mut impl Write, options: &Options) {
    let fields = vec![
        Field::new("Component", "DATASERVER"),
        banner::get_instance_id_field(&options.storage.database.dir),
        Field::new("Public Endpoint", &options.server.public.bind_address),
        Field::new("Internal Endpoint", &options.server.internal.bind_address),
        banner::get_metrics_field(&options.observability.metric),
        banner::get_pprof_field(),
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
pub(crate) fn catch_signals() -> io::Result<UnboundedReceiver<()>> {
    let mut caught = Signals::new([SIGINT, SIGTERM])?;
    let (sender, signals) = unbounded_channel();
    thread::Builder::new()
        .name("oxia-signals".to_owned())
        .spawn(move || {
            for _ in caught.forever() {
                let _ = sender.send(());
            }
        })?;
    Ok(signals)
}

/// Runs a data server until a signal comes, and applies the changes of its
/// options meanwhile.
async fn run(
    options: Options,
    changes: watch::Receiver<Options>,
    signals: UnboundedReceiver<()>,
) -> io::Result<()> {
    let mut server = Server::start(options).await.map_err(io::Error::other)?;
    server.watch_options(changes);
    tracing::info!(
        public_port = server.public_port(),
        internal_port = server.internal_port(),
        "Started the data server"
    );
    serve(server, "data server", signals).await
}

/// Runs `server`, which its logs call the `name`, until one of the `signals` of
/// [`catch_signals`], and closes it then. Fails once the server does, whose
/// slots have all stopped, so that the process ends.
pub(crate) async fn serve<F, R>(
    mut server: Server<F, R>,
    name: &str,
    mut signals: UnboundedReceiver<()>,
) -> io::Result<()>
where
    F: Fs + Clone + Send + Sync + 'static,
    R: ReplicationRpc + 'static,
{
    let failed = {
        let mut failing = pin!(server.wait_failed());
        poll_fn(|cx| {
            if let Poll::Ready(error) = failing.as_mut().poll(cx) {
                return Poll::Ready(Some(error));
            }
            signals.poll_recv(cx).map(|_| None)
        })
        .await
    };
    if let Some(error) = failed {
        return Err(io::Error::other(error));
    }
    tracing::info!("Shutting down the {name}");
    // A signal while it closes is caught too, and ignored, as Go's
    // NotifyContext until the process returns
    server.close().await.map_err(io::Error::other)
}

#[cfg(test)]
#[path = "test/server.rs"]
mod tests;
