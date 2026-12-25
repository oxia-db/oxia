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

//! The options of a data server, from `oxiad/dataserver/option`: the keys of
//! its configuration file, their defaults and their checks.
//!
//! As in Go, a value that isn't set is the zero value of its key, and its
//! default replaces it: a key that is `0` or empty has its default too.

use std::num::NonZeroUsize;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::{env, fs, io};

use oxia_auth::AuthOptions;
use oxia_config::{DEFAULT_INTERNAL_PORT, DEFAULT_PUBLIC_PORT};
use oxia_config::{Duration, ObservabilityOptions};
use oxia_tls::TlsOptions;
use oxia_yaml::{self as codec, null_as_default};

use crate::error::DataServerError;
use serde::Deserialize;

#[cfg(test)]
#[path = "test/option.rs"]
mod tests;

/// The memory, in MiB, that the logs cache their entries in by default.
pub const DEFAULT_WAL_CACHE_SIZE_MB: i64 = 256;

/// The options of a data server, as Go's `Options`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Options {
    /// The ports, and the cores that serve them.
    #[serde(deserialize_with = "null_as_default")]
    pub server: ServerOptions,
    /// The connections to the followers.
    #[serde(deserialize_with = "null_as_default")]
    pub replication: ReplicationOptions,
    /// Where the data is kept, and for how long.
    #[serde(deserialize_with = "null_as_default")]
    pub storage: StorageOptions,
    /// The periodic tasks.
    #[serde(deserialize_with = "null_as_default")]
    pub scheduler: SchedulerOptions,
    /// The behaviors that are rolled out with a flag.
    #[serde(deserialize_with = "null_as_default")]
    pub feature_flags: FeatureFlagsOptions,
    /// The metrics and the logs.
    #[serde(deserialize_with = "null_as_default")]
    pub observability: ObservabilityOptions,
}

/// The ports of a data server, as Go's `ServerOptions`, and its cores.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct ServerOptions {
    /// The port of the clients.
    #[serde(deserialize_with = "null_as_default")]
    pub public: PortOptions,
    /// The port of the coordinator and of the other data servers.
    #[serde(deserialize_with = "null_as_default")]
    pub internal: PortOptions,
    /// The number of cores, which Go doesn't have (D15). When it isn't set,
    /// the CPU limit of the process's cgroup, rounded up, else the number of
    /// CPUs that the process may run on.
    #[serde(deserialize_with = "null_as_default")]
    pub cores: usize,
}

impl ServerOptions {
    /// The number of cores: as set, else the default.
    pub fn cores(&self) -> NonZeroUsize {
        NonZeroUsize::new(self.cores).unwrap_or_else(default_cores)
    }
}

/// A port of a data server, as Go's `PublicServerOptions` and
/// `InternalServerOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct PortOptions {
    /// The address that the port listens on, as `host:port`.
    #[serde(deserialize_with = "null_as_default")]
    pub bind_address: String,
    /// The authentication of the calls.
    #[serde(deserialize_with = "null_as_default")]
    pub auth: AuthOptions,
    /// The TLS of the connections.
    #[serde(deserialize_with = "null_as_default")]
    pub tls: TlsOptions,
}

/// The connections of a leader to its followers, as Go's
/// `ReplicationOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct ReplicationOptions {
    /// Their TLS.
    #[serde(deserialize_with = "null_as_default")]
    pub tls: TlsOptions,
}

/// Where a data server keeps its data, as Go's `StorageOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct StorageOptions {
    /// The logs of the shards.
    #[serde(deserialize_with = "null_as_default")]
    pub wal: WalOptions,
    /// The databases of the shards.
    #[serde(deserialize_with = "null_as_default")]
    pub database: DatabaseOptions,
    /// The notifications of the shards.
    #[serde(deserialize_with = "null_as_default")]
    pub notification: NotificationOptions,
}

/// The logs of the shards, as Go's `WALOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct WalOptions {
    /// The directory of the logs.
    #[serde(deserialize_with = "null_as_default")]
    pub dir: PathBuf,
    /// Whether a write waits for the disk, as Go's. Ignored, with a warning:
    /// every write of a log waits for the disk.
    pub sync: Option<bool>,
    /// How long a log keeps its entries, as Go's. Ignored, with a warning: a
    /// log removes the oldest segment once the database applied it, and a
    /// follower further behind gets a snapshot.
    #[serde(deserialize_with = "null_as_default")]
    pub retention: Duration,
    /// The memory, in MiB, that the logs of the server cache their entries in,
    /// which the cores share. Not in Go.
    #[serde(rename = "cacheSizeMB", deserialize_with = "null_as_default")]
    pub cache_size_mb: i64,
}

impl WalOptions {
    /// Whether a write waits for the disk, as Go's `IsSyncEnabled`.
    #[must_use]
    pub fn is_sync_enabled(&self) -> bool {
        self.sync.unwrap_or(true)
    }

    /// Warns of the options that a Rust data server takes, as Go's, and ignores, when they ask
    /// for another behaviour than its own: every write of a log waits for the disk, and a log
    /// removes its oldest segment once the database applied it.
    pub(crate) fn warn_ignored(&self) {
        if self.sync == Some(false) {
            tracing::warn!(
                "storage.wal.sync is ignored: every write of the wal waits for the disk"
            );
        }
        let default = Duration::from_secs(60 * 60);
        if self.retention != Duration::ZERO && self.retention != default {
            tracing::warn!(
                retention = ?self.retention.to_duration(),
                "storage.wal.retention is ignored: the wal removes a segment once it is applied, \
                 and a follower further behind gets a snapshot"
            );
        }
    }
}

/// The databases of the shards, as Go's `DatabaseOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct DatabaseOptions {
    /// The directory of the databases, and of the `MANIFEST`.
    #[serde(deserialize_with = "null_as_default")]
    pub dir: PathBuf,
    /// The size of the cache of the blocks, in MiB.
    #[serde(rename = "readCacheSizeMB", deserialize_with = "null_as_default")]
    pub read_cache_size_mb: i64,
}

/// The notifications of the shards, as Go's `NotificationOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct NotificationOptions {
    /// How long a shard keeps its notifications.
    #[serde(deserialize_with = "null_as_default")]
    pub retention: Duration,
}

/// The periodic tasks of a data server, as Go's `SchedulerOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct SchedulerOptions {
    /// The checksums of the databases.
    #[serde(deserialize_with = "null_as_default")]
    pub checksum: ChecksumSchedulerOptions,
}

/// The checksums of the databases, as Go's `ChecksumSchedulerOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct ChecksumSchedulerOptions {
    /// How often a shard records the checksum of its database. A negative
    /// interval turns it off; zero is the default, as in Go.
    #[serde(deserialize_with = "null_as_default")]
    pub interval: Duration,
}

/// The behaviors that are rolled out with a flag, as Go's
/// `FeatureFlagsOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct FeatureFlagsOptions {
    /// Whether the public port refuses the calls for the shards of another
    /// node. When it isn't set, it does.
    pub authority_validation: Option<bool>,
}

impl FeatureFlagsOptions {
    /// Whether the public port refuses the calls for the shards of another
    /// node, as Go's `IsAuthorityValidationEnabled`.
    #[must_use]
    pub fn is_authority_validation_enabled(&self) -> bool {
        self.authority_validation.unwrap_or(true)
    }
}

impl Options {
    /// Reads the options from the configuration file at `path`, then fills
    /// their defaults and checks them, as Go's `TryReadAndInitConf` does.
    ///
    /// # Errors
    ///
    /// If the file can't be read, isn't YAML of the options, or if the options
    /// are refused.
    pub fn read(path: &Path) -> Result<Options, DataServerError> {
        let mut options: Options = codec::read_yaml(path)?;
        options.fill_defaults();
        options.validate()?;
        Ok(options)
    }

    /// Gives the options that aren't set their default, as Go's
    /// `WithDefault`.
    pub fn fill_defaults(&mut self) {
        let Options {
            server,
            storage,
            scheduler,
            feature_flags,
            observability,
            ..
        } = self;
        if server.public.bind_address.is_empty() {
            server.public.bind_address = format!("0.0.0.0:{DEFAULT_PUBLIC_PORT}");
        }
        if server.internal.bind_address.is_empty() {
            server.internal.bind_address = format!("0.0.0.0:{DEFAULT_INTERNAL_PORT}");
        }
        server.cores = server.cores().get();
        let StorageOptions {
            wal,
            database,
            notification,
        } = storage;
        if wal.dir.as_os_str().is_empty() {
            wal.dir = PathBuf::from("./data/wal");
        }
        wal.sync = Some(wal.is_sync_enabled());
        if wal.retention == Duration::ZERO {
            wal.retention = Duration::from_secs(60 * 60);
        }
        if wal.cache_size_mb == 0 {
            wal.cache_size_mb = DEFAULT_WAL_CACHE_SIZE_MB;
        }
        if database.dir.as_os_str().is_empty() {
            database.dir = PathBuf::from("./data/db");
        }
        if database.read_cache_size_mb == 0 {
            database.read_cache_size_mb = 100;
        }
        if notification.retention == Duration::ZERO {
            notification.retention = Duration::from_secs(60 * 60);
        }
        if scheduler.checksum.interval == Duration::ZERO {
            scheduler.checksum.interval = Duration::from_secs(5 * 60);
        }
        feature_flags.authority_validation = Some(feature_flags.is_authority_validation_enabled());
        observability.fill_defaults();
    }

    /// Checks the options, as Go's `Validate`: the WAL and the database can't
    /// share their directory. Both keep each shard in
    /// `<dir>/<namespace>/shard-<id>`, and manage it as their own: they would
    /// delete each other's files.
    ///
    /// # Errors
    ///
    /// If the WAL cache has a negative size, if the WAL and the database have
    /// the same directory, or if a relative
    /// directory can't be resolved.
    pub fn validate(&self) -> Result<(), DataServerError> {
        let StorageOptions { wal, database, .. } = &self.storage;
        if wal.cache_size_mb < 0 {
            return Err(DataServerError::InvalidWalCacheSize {
                cache_size_mb: wal.cache_size_mb,
            });
        }
        let wal_dir = resolve_dir(&wal.dir)?;
        let data_dir = resolve_dir(&database.dir)?;
        // Different paths can still name the same directory, such as through
        // a symlink in a parent directory, or on a file system that ignores
        // the case
        if wal_dir == data_dir || is_same_file(&wal_dir, &data_dir) {
            return Err(DataServerError::SameDir {
                wal_dir: wal.dir.clone(),
                data_dir: database.dir.clone(),
            });
        }
        Ok(())
    }
}

/// The number of cores by default (D15): the CPU limit of the process's
/// cgroup, rounded up, else the number of CPUs that it may run on.
fn default_cores() -> NonZeroUsize {
    NonZeroUsize::new(num_cpus::get()).unwrap_or(NonZeroUsize::MIN)
}

/// The absolute path of `dir`, or, when `dir` is a symlink, of its target, as
/// Go's `resolveDir`. The target might not exist yet, and still be the other
/// directory once the data server makes it.
fn resolve_dir(dir: &Path) -> Result<PathBuf, DataServerError> {
    let absolute = if dir.is_absolute() {
        clean(dir)
    } else {
        let cwd = current_dir().map_err(|source| DataServerError::ResolveDir {
            dir: dir.to_owned(),
            source,
        })?;
        clean(&cwd.join(dir))
    };
    match fs::read_link(&absolute) {
        // A relative target is relative to the symlink's directory, which an
        // absolute target replaces
        Ok(target) => Ok(clean(&absolute.with_file_name(target))),
        // Not a symlink
        Err(_) => Ok(absolute),
    }
}

/// The current directory, as Go's `os.Getwd`: `$PWD` when it names the current
/// directory, with the symlinks that the shell went through to it, else the
/// directory itself.
fn current_dir() -> io::Result<PathBuf> {
    if let Some(pwd) = env::var_os("PWD").map(PathBuf::from)
        && pwd.is_absolute()
    {
        // As Go, which fails when the current directory can't be read
        let dot = fs::metadata(".")?;
        if fs::metadata(&pwd).is_ok_and(|pwd| (pwd.dev(), pwd.ino()) == (dot.dev(), dot.ino())) {
            return Ok(pwd);
        }
    }
    env::current_dir()
}

/// Cleans an absolute `path` as Go's `filepath.Clean` does: without its `.`,
/// which its components leave out already, and without each `..` and what it
/// goes up from, without following the symlinks.
fn clean(path: &Path) -> PathBuf {
    let mut clean = PathBuf::new();
    for component in path.components() {
        if component == Component::ParentDir {
            // The parent of the root is the root
            clean.pop();
        } else {
            clean.push(component);
        }
    }
    clean
}

/// Whether `a` and `b` are the same file, as Go's `os.SameFile` of what
/// `os.Stat` gives: not when either can't be read.
fn is_same_file(a: &Path, b: &Path) -> bool {
    match (fs::metadata(a), fs::metadata(b)) {
        (Ok(a), Ok(b)) => (a.dev(), a.ino()) == (b.dev(), b.ino()),
        _ => false,
    }
}
