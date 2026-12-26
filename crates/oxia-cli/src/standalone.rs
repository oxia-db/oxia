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

use std::ffi::OsStr;
use std::io::{self, Write};
use std::path::PathBuf;

use clap::builder::{PossibleValue, TypedValueParser};
use clap::error::ErrorKind;
use clap::{ArgAction, Args};
use oxia_banner::Banner;
use oxia_config::Duration;
use oxia_proto::replication::KeySortingType;
use oxia_server::config::{Config, DEFAULT_WAL_CACHE_SIZE_BYTES};
use oxia_server::error::DataServerError;
use oxia_server::{DataServer, Lifecycle, StandaloneShards};
use oxia_signal::notify_context;

use crate::common::version::{self, Info};

#[derive(Debug, Args)]
#[command(
    about = "Start a single-process Oxia service",
    long_about = "Start Oxia as a single process, which serves the clients without a coordinator.\n\nUse it for development and tests: it doesn't replicate the data.",
    after_help = "Examples:\n  # Start a standalone service on localhost:6648\n  oxia-rs standalone\n\n  # Start a standalone service with 4 shards, and its data under /var/lib/oxia\n  oxia-rs standalone --shards 4 --data-dir /var/lib/oxia/db --wal-dir /var/lib/oxia/wal"
)]
pub(crate) struct Cmd {
    /// Public service bind address
    #[arg(short = 'p', long, default_value = "0.0.0.0:6648")]
    public_addr: String,
    /// Metrics service bind address
    #[arg(short = 'm', long, default_value = "0.0.0.0:8080")]
    metrics_addr: String,
    /// Whether notifications are enabled
    #[arg(long, default_value_t = true, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    notifications_enabled: bool,
    /// Key sorting. allowed: "hierarchical", "natural". Default: "hierarchical"
    #[arg(
        long,
        default_value = "hierarchical",
        value_parser = KeySortingParser,
        hide_default_value = true,
        hide_possible_values = true
    )]
    key_sorting: KeySortingType,
    /// Number of shards
    #[arg(short = 's', long, default_value_t = 1)]
    shards: u32,
    /// Directory for write-ahead-logs, different from --data-dir
    #[arg(long, default_value = "./data/wal")]
    wal_dir: PathBuf,
    /// Retention time for the entries in the write-ahead-log
    #[arg(long, default_value = "1h")]
    wal_retention_time: Duration,
    /// Limit in bytes of the memory that all the write-ahead-logs of the server cache their entries in
    #[arg(long, default_value_t = DEFAULT_WAL_CACHE_SIZE_BYTES)]
    wal_cache_size_bytes: usize,
    /// Whether to sync data in write-ahead-logs
    #[arg(long, default_value_t = true, action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true")]
    wal_sync_data: bool,
    /// Retention time for the db notifications to clients
    #[arg(long, default_value = "1h")]
    notifications_retention_time: Duration,
    /// Directory where to store data
    #[arg(long, default_value = "./data/db")]
    data_dir: PathBuf,
    /// Max size of the shared DB cache
    #[arg(long, default_value_t = 100)]
    db_cache_size_mb: i64,
}

impl Cmd {
    /// Runs the standalone server until SIGINT or SIGTERM, once it has printed
    /// its banner to `out`, if any.
    pub(crate) async fn exec(&self, out: Option<&mut impl Write>) -> io::Result<()> {
        let (config, shards) = (self.config(), self.shards());
        if let Some(out) = out {
            let storage = &config.storage;
            let banner = Banner::new("STANDALONE", Info::current().version)
                .field("Public Endpoint", &config.server.public.bind_address)
                .metrics(&config.observability.metric)
                .pprof()
                .field("WAL Dir", storage.wal.dir.display())
                .field("Data Dir", storage.database.dir.display());
            // As in Go, a banner that can't be written doesn't stop the server
            let _ = write!(out, "{banner}");
        }
        let signalled = notify_context()?;
        version::register_metric(&Info::current());
        let ctx = signalled.child_token();
        let server = DataServer::new(ctx.clone(), config).standalone(shards);
        let started = server.bootstrap().await;
        // A signal that comes during the start ends the process as one that comes after it
        if let Err(DataServerError::Cancelled) = started {
            return Ok(());
        }
        let server = started.map_err(io::Error::other)?;
        tracing::info!(
            public_port = server.public_port(),
            wal_dir = %self.wal_dir.display(),
            data_dir = %self.data_dir.display(),
            "Started the standalone server"
        );
        ctx.cancelled().await;
        // A server that fails cancels it too, and its close says why
        if signalled.is_cancelled() {
            tracing::info!("Shutting down the standalone server");
        }
        server.close().await.map_err(io::Error::other)
    }

    fn shards(&self) -> StandaloneShards {
        StandaloneShards {
            count: self.shards,
            key_sorting: self.key_sorting,
            notifications_enabled: self.notifications_enabled,
        }
    }

    fn config(&self) -> Config {
        let mut config = Config::default();
        config
            .server
            .public
            .bind_address
            .clone_from(&self.public_addr);
        config
            .observability
            .metric
            .bind_address
            .clone_from(&self.metrics_addr);
        config.storage.wal.dir.clone_from(&self.wal_dir);
        config.storage.wal.retention = self.wal_retention_time;
        config.storage.wal.cache_size_bytes = self.wal_cache_size_bytes;
        config.storage.wal.sync = Some(self.wal_sync_data);
        config.storage.notification.retention = self.notifications_retention_time;
        config.storage.database.dir.clone_from(&self.data_dir);
        config.storage.database.read_cache_size_mb = self.db_cache_size_mb;
        config
    }
}

/// The error of a key sorting that isn't one, as Go's `ParseKeySortingType`.
const KEY_SORTING_ERROR: &str = r#"must be one of "natural" or "hierarchical""#;

/// Parses `--key-sorting` as Go's `ParseKeySortingType`, whatever its case,
/// and completes it with Go's descriptions.
#[derive(Debug, Clone, Copy)]
struct KeySortingParser;

impl TypedValueParser for KeySortingParser {
    type Value = KeySortingType;

    fn parse_ref(
        &self,
        cmd: &clap::Command,
        _: Option<&clap::Arg>,
        value: &OsStr,
    ) -> Result<KeySortingType, clap::Error> {
        let parsed = value.to_str().and_then(parse_key_sorting);
        parsed.ok_or_else(|| {
            clap::Error::raw(ErrorKind::ValueValidation, format!("{KEY_SORTING_ERROR}\n"))
                .with_cmd(cmd)
        })
    }

    fn possible_values(&self) -> Option<Box<dyn Iterator<Item = PossibleValue> + '_>> {
        let values = [
            PossibleValue::new("hierarchical")
                .help("Use file-system like hierarchical sorting based on `/`"),
            PossibleValue::new("natural").help("Use natural, byte-wise sorting"),
        ];
        Some(Box::new(values.into_iter()))
    }
}

fn parse_key_sorting(value: &str) -> Option<KeySortingType> {
    match value.to_lowercase().as_str() {
        "" | "unknown" => Some(KeySortingType::UNKNOWN),
        "natural" => Some(KeySortingType::NATURAL),
        "hierarchical" => Some(KeySortingType::HIERARCHICAL),
        _ => None,
    }
}

#[cfg(test)]
#[path = "test/standalone.rs"]
mod tests;
