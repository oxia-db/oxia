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

//! The configuration, its defaults and its checks.

use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use oxia_auth::AuthOptions;
use oxia_config::{
    DEFAULT_INTERNAL_PORT, DEFAULT_PUBLIC_PORT, Duration, ObservabilityOptions, is_same_dir,
};
use oxia_tls::TlsOptions;
use oxia_yaml::{self as codec, fill_unset, null_as_default};
use serde::Deserialize;

use crate::error::DataServerError;

#[cfg(test)]
#[path = "../test/config/config.rs"]
mod tests;

/// The memory, in MiB, that the logs cache their entries in by default.
pub const DEFAULT_WAL_CACHE_SIZE_MB: i64 = 256;

/// The configuration of a data server, as Go's `Options`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Config {
    /// The ports, and the cores that serve them.
    #[serde(deserialize_with = "null_as_default")]
    pub server: PortsConfig,
    /// The connections to the followers.
    #[serde(deserialize_with = "null_as_default")]
    pub replication: ReplicationConfig,
    /// Where the data is kept, and for how long.
    #[serde(deserialize_with = "null_as_default")]
    pub storage: StorageConfig,
    /// The periodic tasks.
    #[serde(deserialize_with = "null_as_default")]
    pub scheduler: SchedulerConfig,
    /// The behaviors that are rolled out with a flag.
    #[serde(deserialize_with = "null_as_default")]
    pub feature_flags: FeatureFlagsConfig,
    /// The metrics and the logs.
    #[serde(deserialize_with = "null_as_default")]
    pub observability: ObservabilityOptions,
}

/// The ports of a data server, as Go's `ServerOptions`, and its cores.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct PortsConfig {
    /// The port of the clients.
    #[serde(deserialize_with = "null_as_default")]
    pub public: PortConfig,
    /// The port of the coordinator and of the other data servers.
    #[serde(deserialize_with = "null_as_default")]
    pub internal: PortConfig,
    /// The number of cores that serve the ports and run the shards, each with a
    /// data slot, which Go doesn't have (D15). When it isn't set, the CPU limit
    /// of the process's cgroup, rounded up, else the number of CPUs that the
    /// process may run on.
    #[serde(deserialize_with = "null_as_default")]
    pub cores: usize,
}

impl PortsConfig {
    fn merge(&mut self, other: Self) {
        let Self {
            public,
            internal,
            cores,
        } = other;
        self.public.merge(public);
        self.internal.merge(internal);
        fill_unset(&mut self.cores, cores);
    }

    /// The number of cores: as set, else the default.
    pub fn cores(&self) -> NonZeroUsize {
        NonZeroUsize::new(self.cores).unwrap_or_else(default_cores)
    }
}

/// A port of a data server, as Go's `PublicServerOptions` and
/// `InternalServerOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct PortConfig {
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

impl PortConfig {
    fn merge(&mut self, other: Self) {
        let Self {
            bind_address,
            auth,
            tls,
        } = other;
        fill_unset(&mut self.bind_address, bind_address);
        self.auth.merge(auth);
        self.tls.merge(tls);
    }
}

/// The connections of a leader to its followers, as Go's
/// `ReplicationOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct ReplicationConfig {
    /// Their TLS.
    #[serde(deserialize_with = "null_as_default")]
    pub tls: TlsOptions,
}

impl ReplicationConfig {
    fn merge(&mut self, other: Self) {
        let Self { tls } = other;
        self.tls.merge(tls);
    }
}

/// Where a data server keeps its data, as Go's `StorageOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct StorageConfig {
    /// The logs of the shards.
    #[serde(deserialize_with = "null_as_default")]
    pub wal: WalConfig,
    /// The databases of the shards.
    #[serde(deserialize_with = "null_as_default")]
    pub database: DatabaseConfig,
    /// The notifications of the shards.
    #[serde(deserialize_with = "null_as_default")]
    pub notification: NotificationConfig,
}

impl StorageConfig {
    fn merge(&mut self, other: Self) {
        let Self {
            wal,
            database,
            notification,
        } = other;
        self.wal.merge(wal);
        self.database.merge(database);
        self.notification.merge(notification);
    }
}

/// The logs of the shards, as Go's `WALOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct WalConfig {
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
    /// which the data slots share. Not in Go.
    #[serde(rename = "cacheSizeMB", deserialize_with = "null_as_default")]
    pub cache_size_mb: i64,
}

impl WalConfig {
    fn merge(&mut self, other: Self) {
        let Self {
            dir,
            sync,
            retention,
            cache_size_mb,
        } = other;
        fill_unset(&mut self.dir, dir);
        fill_unset(&mut self.sync, sync);
        fill_unset(&mut self.retention, retention);
        fill_unset(&mut self.cache_size_mb, cache_size_mb);
    }

    /// Whether a write waits for the disk, as Go's `IsSyncEnabled`.
    #[must_use]
    pub fn is_sync_enabled(&self) -> bool {
        self.sync.unwrap_or(true)
    }

    /// Warns of the keys that a Rust data server takes, as Go's, and ignores, when they ask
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
pub struct DatabaseConfig {
    /// The directory of the databases, and of the `MANIFEST`.
    #[serde(deserialize_with = "null_as_default")]
    pub dir: PathBuf,
    /// The size of the cache of the blocks, in MiB.
    #[serde(rename = "readCacheSizeMB", deserialize_with = "null_as_default")]
    pub read_cache_size_mb: i64,
}

impl DatabaseConfig {
    fn merge(&mut self, other: Self) {
        let Self {
            dir,
            read_cache_size_mb,
        } = other;
        fill_unset(&mut self.dir, dir);
        fill_unset(&mut self.read_cache_size_mb, read_cache_size_mb);
    }
}

/// The notifications of the shards, as Go's `NotificationOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct NotificationConfig {
    /// How long a shard keeps its notifications.
    #[serde(deserialize_with = "null_as_default")]
    pub retention: Duration,
}

impl NotificationConfig {
    fn merge(&mut self, other: Self) {
        let Self { retention } = other;
        fill_unset(&mut self.retention, retention);
    }
}

/// The periodic tasks of a data server, as Go's `SchedulerOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct SchedulerConfig {
    /// The checksums of the databases.
    #[serde(deserialize_with = "null_as_default")]
    pub checksum: ChecksumSchedulerConfig,
}

impl SchedulerConfig {
    fn merge(&mut self, other: Self) {
        let Self { checksum } = other;
        self.checksum.merge(checksum);
    }
}

/// The checksums of the databases, as Go's `ChecksumSchedulerOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct ChecksumSchedulerConfig {
    /// How often a shard records the checksum of its database. A negative
    /// interval turns it off; zero is the default, as in Go.
    #[serde(deserialize_with = "null_as_default")]
    pub interval: Duration,
}

impl ChecksumSchedulerConfig {
    fn merge(&mut self, other: Self) {
        let Self { interval } = other;
        fill_unset(&mut self.interval, interval);
    }
}

/// The behaviors that are rolled out with a flag, as Go's
/// `FeatureFlagsOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct FeatureFlagsConfig {
    /// Whether the public port refuses the calls for the shards of another
    /// node. When it isn't set, it does.
    pub authority_validation: Option<bool>,
}

impl FeatureFlagsConfig {
    fn merge(&mut self, other: Self) {
        let Self {
            authority_validation,
        } = other;
        fill_unset(&mut self.authority_validation, authority_validation);
    }

    /// Whether the public port refuses the calls for the shards of another
    /// node, as Go's `IsAuthorityValidationEnabled`.
    #[must_use]
    pub fn is_authority_validation_enabled(&self) -> bool {
        self.authority_validation.unwrap_or(true)
    }
}

impl Config {
    /// Reads the configuration from the file at `path`, over the `flags`, which
    /// [fill](Self::merge) what the file leaves out, then
    /// [completes](Self::complete) it, as Go's `TryReadAndInitConf` does.
    ///
    /// The zero values count as left out, so a flag wins over a `false` of the
    /// file too, where Go keeps the `false`.
    ///
    /// # Errors
    ///
    /// If the file can't be read, isn't the YAML of a configuration, or if the
    /// configuration is refused.
    pub fn read(path: &Path, flags: Config) -> Result<Config, DataServerError> {
        let mut config: Config = codec::read_yaml(path)?;
        config.merge(flags);
        config.complete()
    }

    /// The configuration with its [defaults](Self::fill_defaults), once it is
    /// [checked](Self::validate).
    ///
    /// # Errors
    ///
    /// If the configuration is refused.
    pub fn complete(mut self) -> Result<Config, DataServerError> {
        self.fill_defaults();
        self.validate()?;
        Ok(self)
    }

    /// Gives the keys that aren't set the values of `other`, such as those of the
    /// flags, as [`fill_unset`] does.
    pub fn merge(&mut self, other: Self) {
        let Self {
            server,
            replication,
            storage,
            scheduler,
            feature_flags,
            observability,
        } = other;
        self.server.merge(server);
        self.replication.merge(replication);
        self.storage.merge(storage);
        self.scheduler.merge(scheduler);
        self.feature_flags.merge(feature_flags);
        self.observability.merge(observability);
    }

    /// Gives the keys that aren't set their default, as Go's `WithDefault`.
    pub fn fill_defaults(&mut self) {
        let Config {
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
        let StorageConfig {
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

    /// Checks the configuration, as Go's `Validate`: the WAL and the database
    /// can't share their directory. Both keep each shard in
    /// `<dir>/<namespace>/shard-<id>`, and manage it as their own: they would
    /// delete each other's files.
    ///
    /// # Errors
    ///
    /// If the WAL cache has a negative size, if the WAL and the database have
    /// the same directory, or if a relative directory can't be resolved.
    pub fn validate(&self) -> Result<(), DataServerError> {
        let StorageConfig { wal, database, .. } = &self.storage;
        if wal.cache_size_mb < 0 {
            return Err(DataServerError::InvalidWalCacheSize {
                cache_size_mb: wal.cache_size_mb,
            });
        }
        if is_same_dir(&wal.dir, &database.dir)? {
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
