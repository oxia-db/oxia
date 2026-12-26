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

use std::path::{Path, PathBuf};

use oxia_config::{
    DEFAULT_INTERNAL_PORT, DEFAULT_PUBLIC_PORT, Duration, ObservabilityOptions, is_same_dir,
};
use oxia_yaml::{self as codec, null_as_default};
use serde::Deserialize;

use super::{
    DEFAULT_WAL_CACHE_SIZE_MB, FeatureFlagsConfig, ReplicationConfig, SchedulerConfig,
    ServerConfig, StorageConfig,
};
use crate::error::DataServerError;

#[cfg(test)]
#[path = "../test/config/config.rs"]
mod tests;

/// The configuration of a data server, as Go's `Options`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Config {
    /// The ports, and the cores that serve them.
    #[serde(deserialize_with = "null_as_default")]
    pub server: ServerConfig,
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
    /// flags, as [`fill_unset`](oxia_yaml::fill_unset) does.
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
