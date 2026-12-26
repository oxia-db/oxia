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

use std::fs::Permissions;
use std::io::ErrorKind;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::process::{Command, Output};
use std::{env, fs, iter};

use oxia_config::{LogOptions, MetricOptions};
use oxia_yaml::CodecError;

use super::*;
use crate::option::dirs::current_dir;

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

    let options = Options::read(&path).unwrap();

    let tls = |cert: &str, key: &str| TlsOptions {
        cert_file: cert.to_owned(),
        key_file: key.to_owned(),
        ..TlsOptions::default()
    };
    let params = r#"{"allowedIssueURLs":"https://example.com","allowedAudiences":"my-app"}"#;
    let expected = Options {
        server: ServerOptions {
            public: PortOptions {
                bind_address: "0.0.0.0:6644".to_owned(),
                auth: AuthOptions {
                    enabled: None,
                    provider: "oidc".to_owned(),
                    provider_params: params.to_owned(),
                },
                tls: tls("/path/to/cert.pem", "/path/to/key.pem"),
            },
            internal: PortOptions {
                bind_address: "0.0.0.0:6645".to_owned(),
                auth: AuthOptions::default(),
                tls: tls("/path/to/internal-cert.pem", "/path/to/internal-key.pem"),
            },
            cores: default_cores().get(),
        },
        replication: ReplicationOptions {
            tls: tls("/path/to/peer-cert.pem", "/path/to/peer-key.pem"),
        },
        storage: StorageOptions {
            wal: WalOptions {
                dir: PathBuf::from("/tmp/wal"),
                sync: Some(true),
                retention: Duration::from_secs(2 * 60 * 60),
                cache_size_mb: 64,
            },
            database: DatabaseOptions {
                dir: PathBuf::from("/tmp/db"),
                read_cache_size_mb: 512,
            },
            notification: NotificationOptions {
                retention: Duration::from_secs(30 * 60),
            },
        },
        scheduler: SchedulerOptions {
            checksum: ChecksumSchedulerOptions {
                interval: Duration::from_secs(5 * 60),
            },
        },
        feature_flags: FeatureFlagsOptions {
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
    assert_eq!(options, expected);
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

    let options = Options::read(&path).unwrap();

    let mut expected = defaults();
    expected.server.public.bind_address = "0.0.0.0:7000".to_owned();
    expected.storage.wal.dir = PathBuf::from("/custom/wal");
    assert_eq!(options, expected);
}

/// The case of Go's `TestServer_EmptyConfigFile`, in `cmd/server`.
#[test]
fn test_options_read_empty_file() {
    let dir = TempDir::new("empty");
    let path = dir.write("");

    let options = Options::read(&path).unwrap();

    assert_eq!(options, defaults());
}

/// The case of Go's `TestServer_ConfigFileNotFound`, in `cmd/server`.
#[test]
fn test_options_read_file_not_found() {
    let error = Options::read(Path::new("/nonexistent/config.yaml")).unwrap_err();

    let DataServerError::ReadOptions(CodecError::Read { source, .. }) = &error else {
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

    let error = Options::read(&path).unwrap_err();

    assert!(
        matches!(
            error,
            DataServerError::ReadOptions(CodecError::Parse { .. })
        ),
        "{error:?}"
    );
    assert!(error.to_string().contains("YAML"), "{error}");
}

/// The options that the file sets are checked, as Go's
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

    let error = Options::read(&path).unwrap_err();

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
fn test_options_read_cores() {
    let dir = TempDir::new("cores");

    let options = Options::read(&dir.write("server:\n  cores: 4\n")).unwrap();

    assert_eq!(options.server.cores, 4);
    let options = Options::read(&dir.write("server:\n  cores: 0\n")).unwrap();
    assert_eq!(options.server.cores, default_cores().get());
    for cores in ["-1", "all"] {
        let path = dir.write(&format!("server:\n  cores: {cores}\n"));
        let error = Options::read(&path).unwrap_err();
        assert!(
            matches!(
                error,
                DataServerError::ReadOptions(CodecError::Parse { .. })
            ),
            "{cores}: {error:?}"
        );
    }
}

/// The durations, as Go reads them: a number needs its unit, and 0 is the
/// default.
#[test]
fn test_options_read_durations() {
    let dir = TempDir::new("durations");
    let read = |retention: &str| {
        let path = dir.write(&format!("storage:\n  wal:\n    retention: {retention}\n"));
        Options::read(&path)
    };

    let options = read("1.5h").unwrap();

    assert_eq!(options.storage.wal.retention, Duration::from_secs(90 * 60));
    let options = read("0").unwrap();
    assert_eq!(options.storage.wal.retention, Duration::from_secs(60 * 60));
    let error = read("90").unwrap_err();
    assert!(
        matches!(
            error,
            DataServerError::ReadOptions(CodecError::Parse { .. })
        ),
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
fn test_options_fill_defaults() {
    let mut options = Options::default();

    options.fill_defaults();

    let expected = Options {
        server: ServerOptions {
            public: PortOptions {
                bind_address: "0.0.0.0:6648".to_owned(),
                ..PortOptions::default()
            },
            internal: PortOptions {
                bind_address: "0.0.0.0:6649".to_owned(),
                ..PortOptions::default()
            },
            cores: default_cores().get(),
        },
        replication: ReplicationOptions::default(),
        storage: StorageOptions {
            wal: WalOptions {
                dir: PathBuf::from("./data/wal"),
                sync: Some(true),
                retention: Duration::from_secs(60 * 60),
                cache_size_mb: DEFAULT_WAL_CACHE_SIZE_MB,
            },
            database: DatabaseOptions {
                dir: PathBuf::from("./data/db"),
                read_cache_size_mb: 100,
            },
            notification: NotificationOptions {
                retention: Duration::from_secs(60 * 60),
            },
        },
        scheduler: SchedulerOptions {
            checksum: ChecksumSchedulerOptions {
                interval: Duration::from_secs(5 * 60),
            },
        },
        feature_flags: FeatureFlagsOptions {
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
    assert_eq!(options, expected);
}

#[test]
fn test_options_fill_defaults_keeps_what_is_set() {
    let mut options = Options::default();
    options.server.public.bind_address = "localhost:1".to_owned();
    options.server.internal.bind_address = "localhost:2".to_owned();
    options.server.cores = 3;
    options.storage.wal.dir = PathBuf::from("wal");
    options.storage.wal.sync = Some(false);
    options.storage.wal.retention = Duration::from_secs(1);
    options.storage.wal.cache_size_mb = 9;
    options.storage.database.dir = PathBuf::from("db");
    options.storage.database.read_cache_size_mb = 7;
    options.storage.notification.retention = Duration::from_secs(2);
    // A negative interval turns the checksums off
    options.scheduler.checksum.interval = Duration::from_secs(-1);
    options.feature_flags.authority_validation = Some(false);
    options.observability.metric.bind_address = "localhost:3".to_owned();
    options.observability.log.level = "warn".to_owned();
    let set = options.clone();

    options.fill_defaults();

    assert_eq!(options, set);
}

/// The case of Go's `TestServer_ConfigurationValidation`, in `cmd/server`:
/// the defaults pass.
#[test]
fn test_options_validate() {
    assert!(defaults().validate().is_ok());
}

/// The cache of the WAL can't have a negative size. Not in Go, which has no such key.
#[test]
fn test_options_validate_rejects_a_negative_wal_cache_size() {
    let mut options = defaults();
    options.storage.wal.cache_size_mb = -1;
    let err = options.validate().unwrap_err();
    assert!(
        matches!(
            err,
            DataServerError::InvalidWalCacheSize { cache_size_mb: -1 }
        ),
        "{err}"
    );
    assert_eq!(err.to_string(), "wal cacheSizeMB must be positive, got -1");
}

/// The cases of Go's `TestStorageOptionsRejectsSameWalAndDataDir`, and more.
#[test]
fn test_options_validate_rejects_same_wal_and_data_dir() {
    let root = TempDir::new("same-dir");
    let dir = root.0.join("data");
    let link = root.0.join("link");
    fs::create_dir(&dir).unwrap();
    symlink(&dir, &link).unwrap();
    fs::create_dir(dir.join("wal")).unwrap();
    fs::create_dir(dir.join("db")).unwrap();
    // Symlinks to directories that don't exist yet
    symlink("new-db", dir.join("new-wal")).unwrap();
    symlink("other", dir.join("other-wal")).unwrap();
    let spelled = PathBuf::from(format!("{}/./", dir.display()));
    let under_root = PathBuf::from(format!("/..{}", dir.display()));
    let cases = [
        ("same path", dir.clone(), dir.clone(), true),
        ("same path spelled differently", spelled, dir.clone(), true),
        (
            "relative and absolute path",
            relative(&dir),
            dir.clone(),
            true,
        ),
        ("symlink to the data dir", link.clone(), dir.clone(), true),
        (
            "symlink to the data dir before it is created",
            dir.join("new-wal"),
            dir.join("new-db"),
            true,
        ),
        (
            "symlink to another dir before it is created",
            dir.join("other-wal"),
            dir.join("new-db"),
            false,
        ),
        ("different dirs", dir.join("wal"), dir.join("db"), false),
        (
            "wal dir inside the data dir",
            dir.join("wal"),
            dir.clone(),
            false,
        ),
        // Not Go's
        ("a parent dir", dir.join("wal/.."), dir.clone(), true),
        (
            "relative dirs before they are created",
            PathBuf::from("oxia-option-missing/../oxia-option-new"),
            PathBuf::from("oxia-option-new"),
            true,
        ),
        ("the parent of the root", under_root, dir.clone(), true),
        (
            "symlink in a parent dir",
            link.join("db"),
            dir.join("db"),
            true,
        ),
    ];
    for (name, wal_dir, data_dir, same) in cases {
        let result = storage(&wal_dir, &data_dir).validate();
        if same {
            let Err(DataServerError::SameDir {
                wal_dir: wal,
                data_dir: data,
            }) = &result
            else {
                panic!("{name}: {result:?}");
            };
            assert_eq!((wal, data), (&wal_dir, &data_dir), "{name}");
            let message = result.unwrap_err().to_string();
            assert!(
                message.contains("are the same directory"),
                "{name}: {message}"
            );
        } else {
            assert!(result.is_ok(), "{name}: {result:?}");
        }
    }
}

/// The cases of Go's `TestStorageOptionsValidateUnresolvableDir`. It runs in
/// a process of its own, as it changes the current directory.
#[test]
fn test_options_validate_unresolvable_dir() {
    if env::var_os(CHILD).is_some() {
        // In the directory, which then can't be searched
        fs::set_permissions(".", Permissions::from_mode(0o000)).unwrap();
        let other = env::temp_dir();
        let cases = [
            ("relative wal dir", Path::new("wal"), other.as_path()),
            ("relative data dir", other.as_path(), Path::new("db")),
        ];
        for (name, wal_dir, data_dir) in cases {
            let error = storage(wal_dir, data_dir).validate().unwrap_err();
            let DataServerError::ResolveDir { source, .. } = &error else {
                panic!("{name}: {error:?}");
            };
            assert_eq!(source.kind(), ErrorKind::PermissionDenied, "{name}");
        }
        // Absolute directories don't need the current one
        assert!(
            storage(&other.join("wal"), &other.join("db"))
                .validate()
                .is_ok()
        );
        return;
    }
    let dir = TempDir::new("unresolvable");
    let cwd = dir.0.join("unsearchable");
    fs::create_dir(&cwd).unwrap();

    // As Go's `t.Chdir`, which sets `$PWD`
    let output = child("test_options_validate_unresolvable_dir", "1", &cwd, &cwd);

    fs::set_permissions(&cwd, Permissions::from_mode(0o755)).unwrap();
    assert_passed(&output);
}

/// A relative directory is relative to `$PWD` when it names the current
/// directory, through a symlink too, as in Go, else to the current directory
/// itself. It runs in a process of its own, as it changes the current
/// directory.
#[test]
fn test_options_validate_resolves_relative_dirs_from_pwd() {
    if let Some(case) = env::var_os(CHILD) {
        let cwd = if case == "pwd" {
            PathBuf::from(env::var_os("PWD").unwrap())
        } else {
            env::current_dir().unwrap()
        };
        // Neither exists, for the paths alone to tell
        let result = storage(Path::new("wal"), &cwd.join("wal")).validate();
        assert!(
            matches!(result, Err(DataServerError::SameDir { .. })),
            "{result:?}"
        );
        return;
    }
    let dir = TempDir::new("pwd");
    let real = dir.0.join("real");
    let link = dir.0.join("link");
    fs::create_dir(&real).unwrap();
    symlink(&real, &link).unwrap();
    let name = "test_options_validate_resolves_relative_dirs_from_pwd";

    // Through the symlink
    assert_passed(&child(name, "pwd", &link, &link));
    // Another directory, and a relative one
    assert_passed(&child(name, "cwd", &link, Path::new("/")));
    assert_passed(&child(name, "cwd", &link, Path::new(".")));
}

#[test]
fn test_server_options_cores() {
    assert_eq!(ServerOptions::default().cores(), default_cores());
    let options = ServerOptions {
        cores: 3,
        ..ServerOptions::default()
    };
    assert_eq!(options.cores().get(), 3);
}

#[test]
fn test_default_cores() {
    assert_eq!(default_cores().get(), num_cpus::get());
}

/// The case of Go's `TestWALOptionsIsSyncEnabled`.
#[test]
fn test_wal_options_is_sync_enabled() {
    let options = |sync| WalOptions {
        sync,
        ..WalOptions::default()
    };
    // Unset, the WAL syncs its writes
    assert!(options(None).is_sync_enabled());
    assert!(!options(Some(false)).is_sync_enabled());
    assert!(options(Some(true)).is_sync_enabled());
}

/// The case of Go's `TestFeatureFlagsOptionsIsAuthorityValidationEnabled`.
#[test]
fn test_feature_flags_options_is_authority_validation_enabled() {
    let options = |authority_validation| FeatureFlagsOptions {
        authority_validation,
    };
    // Unset, the authority is validated
    assert!(options(None).is_authority_validation_enabled());
    assert!(!options(Some(false)).is_authority_validation_enabled());
    assert!(options(Some(true)).is_authority_validation_enabled());
}

/// The variable that tells a test that it runs in a process of its own, and
/// which of its cases.
const CHILD: &str = "OXIA_TEST_CHILD";

/// Runs the case `case` of the test `name` in a process of its own, in `cwd`,
/// with `$PWD` set to `pwd`.
fn child(name: &str, case: &str, cwd: &Path, pwd: &Path) -> Output {
    let (_, module) = module_path!().split_once("::").unwrap();
    oxia_db::tests::output(
        Command::new(env::current_exe().unwrap())
            .args([format!("{module}::{name}").as_str(), "--exact"])
            .env(CHILD, case)
            .env("PWD", pwd)
            .current_dir(cwd),
    )
}

/// Checks that the process of a test ran it, and that it passed.
fn assert_passed(output: &Output) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
}

/// The options with their defaults.
fn defaults() -> Options {
    let mut options = Options::default();
    options.fill_defaults();
    options
}

/// The options with the WAL in `wal_dir` and the database in `data_dir`.
fn storage(wal_dir: &Path, data_dir: &Path) -> Options {
    let mut options = Options::default();
    options.storage.wal.dir = wal_dir.to_owned();
    options.storage.database.dir = data_dir.to_owned();
    options
}

/// `path`, relative to the current directory, as the options resolve it.
fn relative(path: &Path) -> PathBuf {
    let cwd = current_dir().unwrap();
    // Up to the root, then down to the path
    let mut relative: PathBuf = iter::repeat_n("..", cwd.components().count() - 1).collect();
    relative.push(path.strip_prefix("/").unwrap());
    relative
}

/// A directory of the test, removed once dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = env::temp_dir().join(format!("oxia-option-{name}-{}", std::process::id()));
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

/// The options of the log that the Rust server takes and ignores are logged
/// when they ask for another behaviour than its own: every write waits for the
/// disk, and a log trims a segment once it is applied. Not in Go.
#[test]
fn test_wal_options_warn_ignored() {
    let captured = oxia_db::tests::Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_writer({
            let captured = captured.clone();
            move || captured.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        let mut wal = WalOptions::default();
        wal.warn_ignored();
        wal.sync = Some(true);
        wal.retention = Duration::from_secs(60 * 60);
        wal.warn_ignored();
        wal.sync = Some(false);
        wal.retention = Duration::from_secs(60);
        wal.warn_ignored();
    });
    let text = captured.text();
    assert!(text.contains("storage.wal.sync is ignored"), "{text}");
    assert!(text.contains("storage.wal.retention is ignored"), "{text}");
    assert_eq!(text.matches("is ignored").count(), 2, "{text}");
}
