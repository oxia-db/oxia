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

use std::io::ErrorKind;
use std::{env, fs};

use oxia_config::{LogOptions, MetricOptions};
use oxia_db::tests::CapturedLogs;
use oxia_yaml::CodecError;

use super::*;

/// The case of Go's `TestServer_ConfigurationLoading`, in `cmd/server`: every
/// key that the file sets, and the defaults of the others.
#[test]
fn test_options_read() {
    let dir = TempDir::new("read");
    let path = dir.write(
        r#"
server:
  public:
    bindAddress: "0.0.0.0:6644"
    auth:
      provider: "oidc"
      providerParams: '{"allowedIssueURLs":"https://example.com","allowedAudiences":"my-app"}'
    tls:
      certFile: "/path/to/cert.pem"
      keyFile: "/path/to/key.pem"
  internal:
    bindAddress: "0.0.0.0:6645"
    tls:
      certFile: "/path/to/internal-cert.pem"
      keyFile: "/path/to/internal-key.pem"
replication:
  tls:
    certFile: "/path/to/peer-cert.pem"
    keyFile: "/path/to/peer-key.pem"
storage:
  wal:
    dir: "/tmp/wal"
    sync: true
    retention: "2h"
    cacheSizeMB: 64
  database:
    dir: "/tmp/db"
    readCacheSizeMB: 512
  notification:
    retention: "30m"
featureFlags:
  authorityValidation: true
observability:
  metric:
    bindAddress: "0.0.0.0:9090"
  log:
    level: "debug"
"#,
    );

    let config = Config::read(&path, Config::default()).unwrap();

    let tls = |cert: &str, key: &str| TlsOptions {
        cert_file: cert.to_owned(),
        key_file: key.to_owned(),
        ..TlsOptions::default()
    };
    let params = r#"{"allowedIssueURLs":"https://example.com","allowedAudiences":"my-app"}"#;
    let expected = Config {
        server: PortsConfig {
            public: PortConfig {
                bind_address: "0.0.0.0:6644".to_owned(),
                auth: AuthOptions {
                    enabled: None,
                    provider: "oidc".to_owned(),
                    provider_params: params.to_owned(),
                },
                tls: tls("/path/to/cert.pem", "/path/to/key.pem"),
            },
            internal: PortConfig {
                bind_address: "0.0.0.0:6645".to_owned(),
                auth: AuthOptions::default(),
                tls: tls("/path/to/internal-cert.pem", "/path/to/internal-key.pem"),
            },
            cores: default_cores().get(),
        },
        replication: ReplicationConfig {
            tls: tls("/path/to/peer-cert.pem", "/path/to/peer-key.pem"),
        },
        storage: StorageConfig {
            wal: WalConfig {
                dir: PathBuf::from("/tmp/wal"),
                sync: Some(true),
                retention: Duration::from_secs(2 * 60 * 60),
                cache_size_mb: 64,
            },
            database: DatabaseConfig {
                dir: PathBuf::from("/tmp/db"),
                read_cache_size_mb: 512,
            },
            notification: NotificationConfig {
                retention: Duration::from_secs(30 * 60),
            },
        },
        scheduler: SchedulerConfig {
            checksum: ChecksumSchedulerConfig {
                interval: Duration::from_secs(5 * 60),
            },
        },
        feature_flags: FeatureFlagsConfig {
            authority_validation: Some(true),
        },
        observability: ObservabilityOptions {
            metric: MetricOptions {
                enabled: None,
                bind_address: "0.0.0.0:9090".to_owned(),
                tls: TlsOptions::default(),
            },
            log: LogOptions {
                level: "debug".to_owned(),
            },
        },
    };
    assert_eq!(config, expected);
}

/// The case of Go's `TestServer_ConfigurationWithDefaults`, in `cmd/server`.
#[test]
fn test_options_read_fills_defaults() {
    let dir = TempDir::new("partial");
    let path = dir.write(
        r#"
server:
  public:
    bindAddress: "0.0.0.0:7000"
storage:
  wal:
    dir: "/custom/wal"
"#,
    );

    let config = Config::read(&path, Config::default()).unwrap();

    let mut expected = defaults();
    expected.server.public.bind_address = "0.0.0.0:7000".to_owned();
    expected.storage.wal.dir = PathBuf::from("/custom/wal");
    assert_eq!(config, expected);
}

/// The case of Go's `TestServer_EmptyConfigFile`, in `cmd/server`.
#[test]
fn test_options_read_empty_file() {
    let dir = TempDir::new("empty");
    let path = dir.write("");

    let config = Config::read(&path, Config::default()).unwrap();

    assert_eq!(config, defaults());
}

/// The case of Go's `TestServer_ConfigFileNotFound`, in `cmd/server`.
#[test]
fn test_options_read_file_not_found() {
    let error = Config::read(Path::new("/nonexistent/config.yaml"), Config::default()).unwrap_err();

    let DataServerError::ReadConfig(CodecError::Read { source, .. }) = &error else {
        panic!("{error:?}");
    };
    assert_eq!(source.kind(), ErrorKind::NotFound);
}

/// The case of Go's `TestServer_InvalidYAML`, in `cmd/server`.
#[test]
fn test_options_read_invalid_yaml() {
    let dir = TempDir::new("invalid");
    let path = dir.write(
        r"
server:
  public:
    bindAddress: [invalid yaml syntax
",
    );

    let error = Config::read(&path, Config::default()).unwrap_err();

    assert!(
        matches!(error, DataServerError::ReadConfig(CodecError::Parse { .. })),
        "{error:?}"
    );
    assert!(error.to_string().contains("YAML"), "{error}");
}

/// The configuration that the file sets is checked, as Go's
/// `TestReadConf_ValidationError`, in `common/codec`, checks.
#[test]
fn test_options_read_rejects_invalid_options() {
    let dir = TempDir::new("rejected");
    let path = dir.write(
        r"
storage:
  wal:
    dir: /tmp/shared
  database:
    dir: /tmp/shared
",
    );

    let error = Config::read(&path, Config::default()).unwrap_err();

    assert!(
        matches!(error, DataServerError::SameDir { .. }),
        "{error:?}"
    );
    // Go's message
    assert_eq!(
        error.to_string(),
        "wal dir \"/tmp/shared\" and data dir \"/tmp/shared\" are the same directory, which the WAL and \
         the database cannot share: use another wal dir, and to keep the data of an existing node, move the \
         WAL segment files (*.txnx, *.idxx, *.txn, *.idx) of each <namespace>/shard-<id> directory into the \
         same path under it"
    );
}

/// The cores, which Go's file doesn't have: a number, and 0 for the default.
#[test]
fn test_config_read_cores() {
    let dir = TempDir::new("cores");

    let config = Config::read(&dir.write("server:\n  cores: 4\n"), Config::default()).unwrap();

    assert_eq!(config.server.cores, 4);
    let config = Config::read(&dir.write("server:\n  cores: 0\n"), Config::default()).unwrap();
    assert_eq!(config.server.cores, default_cores().get());
    for cores in ["-1", "all"] {
        let path = dir.write(&format!("server:\n  cores: {cores}\n"));
        let error = Config::read(&path, Config::default()).unwrap_err();
        assert!(
            matches!(error, DataServerError::ReadConfig(CodecError::Parse { .. })),
            "{cores}: {error:?}"
        );
    }
}

/// The durations, as Go reads them: a number needs its unit, and 0 is the
/// default.
#[test]
fn test_config_read_durations() {
    let dir = TempDir::new("durations");
    let read = |retention: &str| {
        let path = dir.write(&format!("storage:\n  wal:\n    retention: {retention}\n"));
        Config::read(&path, Config::default())
    };

    let config = read("1.5h").unwrap();

    assert_eq!(config.storage.wal.retention, Duration::from_secs(90 * 60));
    let config = read("0").unwrap();
    assert_eq!(config.storage.wal.retention, Duration::from_secs(60 * 60));
    let error = read("90").unwrap_err();
    assert!(
        matches!(error, DataServerError::ReadConfig(CodecError::Parse { .. })),
        "{error:?}"
    );
    assert!(
        error
            .to_string()
            .contains(r#"missing unit in duration "90""#),
        "{error}"
    );
}

#[test]
fn test_config_fill_defaults() {
    let mut config = Config::default();

    config.fill_defaults();

    let expected = Config {
        server: PortsConfig {
            public: PortConfig {
                bind_address: "0.0.0.0:6648".to_owned(),
                ..PortConfig::default()
            },
            internal: PortConfig {
                bind_address: "0.0.0.0:6649".to_owned(),
                ..PortConfig::default()
            },
            cores: default_cores().get(),
        },
        replication: ReplicationConfig::default(),
        storage: StorageConfig {
            wal: WalConfig {
                dir: PathBuf::from("./data/wal"),
                sync: Some(true),
                retention: Duration::from_secs(60 * 60),
                cache_size_mb: DEFAULT_WAL_CACHE_SIZE_MB,
            },
            database: DatabaseConfig {
                dir: PathBuf::from("./data/db"),
                read_cache_size_mb: 100,
            },
            notification: NotificationConfig {
                retention: Duration::from_secs(60 * 60),
            },
        },
        scheduler: SchedulerConfig {
            checksum: ChecksumSchedulerConfig {
                interval: Duration::from_secs(5 * 60),
            },
        },
        feature_flags: FeatureFlagsConfig {
            authority_validation: Some(true),
        },
        observability: ObservabilityOptions {
            metric: MetricOptions {
                bind_address: "0.0.0.0:8080".to_owned(),
                ..MetricOptions::default()
            },
            log: LogOptions {
                level: "info".to_owned(),
            },
        },
    };
    assert_eq!(config, expected);
}

#[test]
fn test_config_fill_defaults_keeps_what_is_set() {
    let mut config = Config::default();
    config.server.public.bind_address = "localhost:1".to_owned();
    config.server.internal.bind_address = "localhost:2".to_owned();
    config.server.cores = 3;
    config.storage.wal.dir = PathBuf::from("wal");
    config.storage.wal.sync = Some(false);
    config.storage.wal.retention = Duration::from_secs(1);
    config.storage.wal.cache_size_mb = 9;
    config.storage.database.dir = PathBuf::from("db");
    config.storage.database.read_cache_size_mb = 7;
    config.storage.notification.retention = Duration::from_secs(2);
    // A negative interval turns the checksums off
    config.scheduler.checksum.interval = Duration::from_secs(-1);
    config.feature_flags.authority_validation = Some(false);
    config.observability.metric.bind_address = "localhost:3".to_owned();
    config.observability.log.level = "warn".to_owned();
    let set = config.clone();

    config.fill_defaults();

    assert_eq!(config, set);
}

/// The case of Go's `TestServer_ConfigurationValidation`, in `cmd/server`:
/// the defaults pass.
#[test]
fn test_options_validate() {
    assert!(defaults().validate().is_ok());
}

/// The cache of the WAL can't have a negative size. Not in Go, which has no such key.
#[test]
fn test_config_validate_rejects_a_negative_wal_cache_size() {
    let mut config = defaults();
    config.storage.wal.cache_size_mb = -1;
    let err = config.validate().unwrap_err();
    assert!(
        matches!(
            err,
            DataServerError::InvalidWalCacheSize { cache_size_mb: -1 }
        ),
        "{err}"
    );
    assert_eq!(err.to_string(), "wal cacheSizeMB must be positive, got -1");
}

#[test]
fn test_ports_config_cores() {
    assert_eq!(PortsConfig::default().cores(), default_cores());
    let config = PortsConfig {
        cores: 3,
        ..PortsConfig::default()
    };
    assert_eq!(config.cores().get(), 3);
}

#[test]
fn test_default_cores() {
    assert_eq!(default_cores().get(), num_cpus::get());
}

/// The case of Go's `TestWALOptionsIsSyncEnabled`.
#[test]
fn test_wal_options_is_sync_enabled() {
    let config = |sync| WalConfig {
        sync,
        ..WalConfig::default()
    };
    // Unset, the WAL syncs its writes
    assert!(config(None).is_sync_enabled());
    assert!(!config(Some(false)).is_sync_enabled());
    assert!(config(Some(true)).is_sync_enabled());
}

/// The case of Go's `TestFeatureFlagsOptionsIsAuthorityValidationEnabled`.
#[test]
fn test_feature_flags_options_is_authority_validation_enabled() {
    let config = |authority_validation| FeatureFlagsConfig {
        authority_validation,
    };
    // Unset, the authority is validated
    assert!(config(None).is_authority_validation_enabled());
    assert!(!config(Some(false)).is_authority_validation_enabled());
    assert!(config(Some(true)).is_authority_validation_enabled());
}

/// Each key, whatever its section, takes the value of the other configuration
/// when it isn't set, and keeps its own when it is.
#[test]
fn test_config_merge() {
    let set = every_key("set", true);

    let mut merged = Config::default();
    merged.merge(set.clone());
    assert_eq!(merged, set);

    merged.merge(every_key("other", false));
    assert_eq!(merged, set);

    merged.merge(Config::default());
    assert_eq!(merged, set);
}

/// A section that is set in part takes the rest of the other one.
#[test]
fn test_config_merge_fills_the_rest_of_a_section() {
    let set = every_key("set", true);
    let mut merged = Config::default();
    merged.server.internal.tls.cert_file = "cert".to_owned();
    merged.storage.wal.sync = Some(false);
    merged.storage.database.read_cache_size_mb = 5;

    merged.merge(set.clone());

    let mut expected = set;
    expected.server.internal.tls.cert_file = "cert".to_owned();
    expected.storage.wal.sync = Some(false);
    expected.storage.database.read_cache_size_mb = 5;
    assert_eq!(merged, expected);
}

/// A configuration with a value for every key, which no two keys of a type
/// share but the booleans: those of `name` and `set` differ from those of
/// another name and `!set`. It names every field, so a new one goes here too.
fn every_key(name: &str, set: bool) -> Config {
    let number = |number: i64| if set { number } else { number + 100 };
    let version = |version: u16| if set { version } else { version + 100 };
    let duration = |seconds| Duration::from_secs(number(seconds));
    let tls = |port: &str, first: u16| TlsOptions {
        enabled: Some(set),
        cert_file: format!("{name}-{port}-cert"),
        key_file: format!("{name}-{port}-key"),
        cipher_suites: vec![version(first)],
        min_version: version(first + 1),
        max_version: version(first + 2),
        trusted_ca_file: format!("{name}-{port}-ca"),
        insecure_skip_verify: set,
        server_name: format!("{name}-{port}-server"),
        client_auth: set,
    };
    let port = |port: &str, first| PortConfig {
        bind_address: format!("{name}-{port}-address"),
        auth: AuthOptions {
            enabled: Some(set),
            provider: format!("{name}-{port}-provider"),
            provider_params: format!("{name}-{port}-params"),
        },
        tls: tls(port, first),
    };
    Config {
        server: PortsConfig {
            public: port("public", 10),
            internal: port("internal", 20),
            cores: if set { 1 } else { 2 },
        },
        replication: ReplicationConfig {
            tls: tls("replication", 30),
        },
        storage: StorageConfig {
            wal: WalConfig {
                dir: PathBuf::from(format!("{name}-wal")),
                sync: Some(set),
                retention: duration(1),
                cache_size_mb: number(1),
            },
            database: DatabaseConfig {
                dir: PathBuf::from(format!("{name}-db")),
                read_cache_size_mb: number(2),
            },
            notification: NotificationConfig {
                retention: duration(2),
            },
        },
        scheduler: SchedulerConfig {
            checksum: ChecksumSchedulerConfig {
                interval: duration(3),
            },
        },
        feature_flags: FeatureFlagsConfig {
            authority_validation: Some(set),
        },
        observability: ObservabilityOptions {
            metric: MetricOptions {
                enabled: Some(set),
                bind_address: format!("{name}-metric-address"),
                tls: tls("metric", 40),
            },
            log: LogOptions {
                level: format!("{name}-level"),
            },
        },
    }
}

/// The configuration with its defaults.
fn defaults() -> Config {
    let mut config = Config::default();
    config.fill_defaults();
    config
}

/// A directory of the test, removed once dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = env::temp_dir().join(format!("oxia-config-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }

    /// Writes `yaml` in the configuration file of the directory.
    fn write(&self, yaml: &str) -> PathBuf {
        let path = self.0.join("config.yaml");
        fs::write(&path, yaml).unwrap();
        path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// The keys of the log that the Rust server takes and ignores are logged
/// when they ask for another behaviour than its own: every write waits for the
/// disk, and a log trims a segment once it is applied. Not in Go.
#[test]
fn test_wal_config_warn_ignored() {
    let logs = CapturedLogs::new(tracing::Level::WARN);
    let mut wal = WalConfig::default();
    wal.warn_ignored();
    wal.sync = Some(true);
    wal.retention = Duration::from_secs(60 * 60);
    wal.warn_ignored();
    assert!(logs.lines("is ignored").is_empty());
    wal.sync = Some(false);
    wal.retention = Duration::from_secs(60);
    wal.warn_ignored();
    assert_eq!(logs.lines("storage.wal.sync is ignored").len(), 1);
    assert_eq!(logs.lines("storage.wal.retention is ignored").len(), 1);
    assert_eq!(logs.lines("is ignored").len(), 2);
}
