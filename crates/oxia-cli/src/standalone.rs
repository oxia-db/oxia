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
use oxia_common::option::Duration;
use oxia_dataserver::option::Options;
use oxia_dataserver::standalone::{Standalone, StandaloneConfig};
use oxia_proto::replication::KeySortingType;

use crate::common::banner::{self, Field};
use crate::common::version::{self, Info};
use crate::server::catch_signals;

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
    /// its banner to the output that `banner` opens, if any.
    pub(crate) fn exec<W: Write>(&self, banner: Option<impl FnOnce() -> W>) -> io::Result<()> {
        let config = self.config();
        if let Some(out) = banner {
            print_banner(&mut out(), &config.data_server_options);
        }
        let signals = catch_signals()?;
        version::register_metric(&Info::current());
        let standalone = Standalone::try_new(config).map_err(io::Error::other)?;
        tracing::info!(
            public_port = standalone.public_port(),
            wal_dir = %self.wal_dir.display(),
            data_dir = %self.data_dir.display(),
            "Started the standalone server"
        );
        let _ = signals.recv();
        tracing::info!("Shutting down the standalone server");
        standalone.close().map_err(io::Error::other)
    }

    fn config(&self) -> StandaloneConfig {
        let mut options = Options::default();
        options
            .server
            .public
            .bind_address
            .clone_from(&self.public_addr);
        options
            .observability
            .metric
            .bind_address
            .clone_from(&self.metrics_addr);
        options.storage.wal.dir.clone_from(&self.wal_dir);
        options.storage.wal.retention = self.wal_retention_time;
        options.storage.wal.sync = Some(self.wal_sync_data);
        options.storage.notification.retention = self.notifications_retention_time;
        options.storage.database.dir.clone_from(&self.data_dir);
        options.storage.database.read_cache_size_mb = self.db_cache_size_mb;
        StandaloneConfig {
            data_server_options: options,
            num_shards: self.shards,
            notifications_enabled: self.notifications_enabled,
            key_sorting: self.key_sorting,
        }
    }
}

fn print_banner(out: &mut impl Write, options: &Options) {
    let fields = vec![
        Field::new("Component", "STANDALONE"),
        Field::new("Public Endpoint", &options.server.public.bind_address),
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
mod tests {
    use clap::{CommandFactory, Parser};

    use super::*;

    #[derive(Debug, Parser)]
    #[command(name = "oxia-rs")]
    enum Root {
        Standalone(Cmd),
    }

    fn parse(args: &[&str]) -> Result<Cmd, clap::Error> {
        let args = ["oxia-rs", "standalone"]
            .into_iter()
            .chain(args.iter().copied());
        Root::try_parse_from(args).map(|Root::Standalone(cmd)| cmd)
    }

    #[test]
    fn test_standalone_rejects_positional_args() {
        let error = parse(&["--wal-sync-data", "false"]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UnknownArgument);
        assert!(error.to_string().contains("'false'"), "{error}");
    }

    #[test]
    fn test_standalone_pre_run_e_applies_flags() {
        let cmd = parse(&[
            "--key-sorting",
            "natural",
            "--wal-retention-time",
            "5m",
            "--notifications-retention-time",
            "7m",
            "--notifications-enabled=false",
            "--wal-sync-data=false",
            "-s",
            "4",
            "-p",
            "127.0.0.1:7000",
            "-m",
            "127.0.0.1:7001",
            "--wal-dir",
            "/tmp/wal",
            "--data-dir",
            "/tmp/db",
            "--db-cache-size-mb",
            "7",
        ])
        .unwrap();
        let config = cmd.config();
        assert_eq!(config.key_sorting, KeySortingType::NATURAL);
        assert_eq!(config.num_shards, 4);
        assert!(!config.notifications_enabled);
        let options = &config.data_server_options;
        let minutes = |minutes: i64| Duration::from_secs(minutes * 60);
        assert_eq!(options.storage.wal.retention, minutes(5));
        assert_eq!(options.storage.notification.retention, minutes(7));
        assert_eq!(options.storage.wal.sync, Some(false));
        assert_eq!(options.server.public.bind_address, "127.0.0.1:7000");
        assert_eq!(options.observability.metric.bind_address, "127.0.0.1:7001");
        assert_eq!(options.storage.wal.dir, PathBuf::from("/tmp/wal"));
        assert_eq!(options.storage.database.dir, PathBuf::from("/tmp/db"));
        assert_eq!(options.storage.database.read_cache_size_mb, 7);
    }

    #[test]
    fn test_standalone_defaults() {
        let config = parse(&[]).unwrap().config();
        assert_eq!(config.key_sorting, KeySortingType::HIERARCHICAL);
        assert_eq!(config.num_shards, 1);
        assert!(config.notifications_enabled);
        let options = &config.data_server_options;
        assert_eq!(options.storage.wal.retention, Duration::from_secs(3600));
        assert_eq!(
            options.storage.notification.retention,
            Duration::from_secs(3600)
        );
        assert_eq!(options.storage.wal.sync, Some(true));
        assert_eq!(options.server.public.bind_address, "0.0.0.0:6648");
        assert_eq!(options.observability.metric.bind_address, "0.0.0.0:8080");
        assert_eq!(options.storage.wal.dir, PathBuf::from("./data/wal"));
        assert_eq!(options.storage.database.dir, PathBuf::from("./data/db"));
        assert_eq!(options.storage.database.read_cache_size_mb, 100);
        let cmd = parse(&["--notifications-enabled", "--wal-sync-data"]).unwrap();
        assert!(cmd.notifications_enabled && cmd.wal_sync_data);
    }

    #[test]
    fn test_standalone_pre_run_e_rejects_invalid_key_sorting() {
        let error = parse(&["--key-sorting", "random"]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ValueValidation);
        assert!(error.to_string().contains(KEY_SORTING_ERROR), "{error}");
    }

    #[test]
    fn test_parse_key_sorting() {
        for (value, expected) in [
            ("", KeySortingType::UNKNOWN),
            ("Unknown", KeySortingType::UNKNOWN),
            ("NATURAL", KeySortingType::NATURAL),
            ("hierarchical", KeySortingType::HIERARCHICAL),
        ] {
            assert_eq!(parse_key_sorting(value), Some(expected), "{value}");
        }
        assert_eq!(parse_key_sorting("random"), None);
    }

    #[test]
    fn test_standalone_key_sorting_completion() {
        let mut out = Vec::new();
        clap_complete::generate(
            clap_complete::Shell::Zsh,
            &mut Root::command(),
            "oxia-rs",
            &mut out,
        );
        let script = String::from_utf8(out).unwrap();
        assert!(
            script.contains(
                r#"hierarchical\:"Use file-system like hierarchical sorting based on \`/\`""#
            ),
            "{script}"
        );
        assert!(
            script.contains(r#"natural\:"Use natural, byte-wise sorting""#),
            "{script}"
        );
    }
}
