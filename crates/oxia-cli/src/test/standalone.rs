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
        "--wal-cache-size-bytes",
        "9",
    ])
    .unwrap();
    let (config, shards) = (cmd.config(), cmd.shards());
    assert_eq!(shards.key_sorting, KeySortingType::NATURAL);
    assert_eq!(shards.count, 4);
    assert!(!shards.notifications_enabled);
    let minutes = |minutes: i64| Duration::from_secs(minutes * 60);
    assert_eq!(config.storage.wal.retention, minutes(5));
    assert_eq!(config.storage.notification.retention, minutes(7));
    assert_eq!(config.storage.wal.sync, Some(false));
    assert_eq!(config.server.public.bind_address, "127.0.0.1:7000");
    assert_eq!(config.observability.metric.bind_address, "127.0.0.1:7001");
    assert_eq!(config.storage.wal.dir, PathBuf::from("/tmp/wal"));
    assert_eq!(config.storage.database.dir, PathBuf::from("/tmp/db"));
    assert_eq!(config.storage.database.read_cache_size_mb, 7);
    assert_eq!(config.storage.wal.cache_size_bytes, 9);
}

#[test]
fn test_standalone_defaults() {
    let cmd = parse(&[]).unwrap();
    let (config, shards) = (cmd.config(), cmd.shards());
    assert_eq!(shards.key_sorting, KeySortingType::HIERARCHICAL);
    assert_eq!(shards.count, 1);
    assert!(shards.notifications_enabled);
    assert_eq!(config.storage.wal.retention, Duration::from_secs(3600));
    assert_eq!(
        config.storage.notification.retention,
        Duration::from_secs(3600)
    );
    assert_eq!(config.storage.wal.sync, Some(true));
    assert_eq!(config.server.public.bind_address, "0.0.0.0:6648");
    assert_eq!(config.observability.metric.bind_address, "0.0.0.0:8080");
    assert_eq!(config.storage.wal.dir, PathBuf::from("./data/wal"));
    assert_eq!(config.storage.database.dir, PathBuf::from("./data/db"));
    assert_eq!(config.storage.database.read_cache_size_mb, 100);
    assert_eq!(config.storage.wal.cache_size_bytes, 268_435_456);
    // What no flag sets
    assert_eq!(config.scheduler.checksum.interval, Duration::from_secs(-1));
    assert_eq!(config.replication, Config::default().replication);
    let cmd = parse(&["--notifications-enabled", "--wal-sync-data"]).unwrap();
    assert!(cmd.notifications_enabled && cmd.wal_sync_data);
}

#[test]
fn test_standalone_rejects_a_negative_wal_cache_size() {
    let error = parse(&["--wal-cache-size-bytes=-1"]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ValueValidation);
    assert!(
        error.to_string().contains("--wal-cache-size-bytes"),
        "{error}"
    );
    parse(&["--wal-cache-size-bytes", "-1"]).unwrap_err();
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
