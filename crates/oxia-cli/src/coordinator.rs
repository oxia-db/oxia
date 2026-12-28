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

use clap::{ArgAction, Args};
use oxia_async::{CancellationToken, Tasks};
use oxia_banner::Banner;
use oxia_coordinator::config::{Config, CoordinatorConfig};
use oxia_coordinator::{Coordinator, Lifecycle};
use oxia_signal::notify_context;
use oxia_tls::TlsOptions;

use crate::common::tls_version::parse_tls_version;
use crate::common::version::{self, Info};

#[derive(Debug, Args)]
#[command(
    about = "Start a coordinator",
    long_about = "Start an Oxia coordinator, which manages the cluster: it assigns the shards to the data servers,\nelects their leaders, and balances them.\nConfigure it with the flags, or with a configuration file passed with --sconfig, which the coordinator\nreloads when it changes.",
    after_help = "Examples:\n  # Start a coordinator from a configuration file\n  oxia-rs coordinator --sconfig conf/coordinator.yaml"
)]
pub(crate) struct Cmd {
    /// server config file path
    #[arg(long)]
    sconfig: Option<PathBuf>,
    /// Internal service bind address
    #[arg(short = 'i', long, default_value = "0.0.0.0:6649")]
    internal_addr: String,
    /// Public service bind address
    // `--admin-addr` and `-a`, its former names, are taken too, and not shown, as in Go
    #[arg(
        short = 'p',
        long,
        short_alias = 'a',
        alias = "admin-addr",
        default_value = "0.0.0.0:6651"
    )]
    public_addr: String,
    /// Metrics service bind address
    #[arg(short = 'm', long, default_value = "0.0.0.0:8080")]
    metrics_addr: String,
    /// Metadata provider implementation: file, configmap or memory
    #[arg(long, default_value = "file")]
    metadata: String,
    /// Kubernetes namespace for oxia config maps
    #[arg(long, default_value = "")]
    k8s_namespace: String,
    /// `ConfigMap` name for cluster status configmap
    #[arg(long, default_value = "")]
    k8s_configmap_name: String,
    /// Cluster status file name or full path when using the 'file' provider; a full path is allowed when no
    /// metadata file directory is configured
    #[arg(long, default_value = "data/cluster-status.json")]
    file_clusters_status_path: PathBuf,
    /// Deprecated cluster config file path; configure cluster config through metadata.file.configName or
    /// metadata.kubernetes.configName
    #[arg(short = 'f', long, alias = "conf", hide = true, default_value = "")]
    cconfig: String,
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
    /// Runs the coordinator until SIGINT or SIGTERM, once it has printed its banner to `out`, if any.
    pub(crate) async fn exec(&self, out: Option<&mut impl Write>) -> io::Result<()> {
        // Checked before the banner, as Go does. The coordinator follows the file as it changes
        let config = match &self.sconfig {
            Some(path) => CoordinatorConfig::read(path, self.flags()),
            None => self.flags().complete().map(CoordinatorConfig::from),
        };
        let config = config.map_err(io::Error::other)?;
        if let Some(out) = out {
            let config = config.config();
            let banner = Banner::new("COORDINATOR", Info::current().version)
                .field("Public Endpoint", &config.server.public.bind_address)
                .field("Internal Endpoint", &config.server.internal.bind_address)
                .metrics(config.observability.metric.url().as_deref())
                .pprof();
            // As in Go, a banner that can't be written doesn't stop the coordinator
            let _ = write!(out, "{banner}");
        }
        let tasks = Tasks::new(CancellationToken::new());
        let signalled = notify_context(&tasks)?;
        version::register_metric(&Info::current());
        let mut coordinator = Coordinator::new(signalled, config);
        let served = async {
            coordinator.bootstrap().await.map_err(io::Error::other)?;
            tracing::info!("Shutting down the coordinator");
            coordinator.close().await.map_err(io::Error::other)
        };
        let served = served.await;
        tasks.close().await;
        served
    }

    /// The configuration of the flags, which a file goes over.
    fn flags(&self) -> Config {
        let mut config = Config::default();
        config.cluster.config_path.clone_from(&self.cconfig);
        let server = &mut config.server;
        server.public.bind_address.clone_from(&self.public_addr);
        server.internal.bind_address.clone_from(&self.internal_addr);
        config
            .observability
            .metric
            .bind_address
            .clone_from(&self.metrics_addr);
        let metadata = &mut config.metadata;
        metadata.provider_name.clone_from(&self.metadata);
        metadata
            .kubernetes
            .namespace
            .clone_from(&self.k8s_namespace);
        metadata
            .kubernetes
            .status_name
            .clone_from(&self.k8s_configmap_name);
        metadata
            .file
            .status_name
            .clone_from(&self.file_clusters_status_path);
        config.server.internal.tls = TlsOptions {
            cert_file: self.tls_cert_file.clone(),
            key_file: self.tls_key_file.clone(),
            min_version: self.tls_min_version,
            max_version: self.tls_max_version,
            trusted_ca_file: self.tls_trusted_ca_file.clone(),
            insecure_skip_verify: self.tls_insecure_skip_verify,
            client_auth: self.tls_client_auth,
            ..TlsOptions::default()
        };
        config.controller.tls = TlsOptions {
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

#[cfg(test)]
#[path = "test/coordinator.rs"]
mod tests;
