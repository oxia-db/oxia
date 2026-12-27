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

//! Where a data server keeps its data.

use oxia_config::is_same_dir;
use oxia_yaml::null_as_default;
use serde::Deserialize;

use super::{DatabaseConfig, NotificationConfig, WalConfig};
use crate::error::DataServerError;

#[cfg(test)]
#[path = "../../test/config/storage/storage.rs"]
mod tests;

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
    pub(in crate::config) fn merge(&mut self, other: Self) {
        let Self {
            wal,
            database,
            notification,
        } = other;
        self.wal.merge(wal);
        self.database.merge(database);
        self.notification.merge(notification);
    }

    /// Gives the keys that aren't set their default, as Go's `WithDefault`.
    pub(in crate::config) fn fill_defaults(&mut self) {
        self.wal.fill_defaults();
        self.database.fill_defaults();
        self.notification.fill_defaults();
    }

    /// Checks that the logs don't share their directory with the databases. Both keep each shard in
    /// `<dir>/<namespace>/shard-<id>`, and manage it as their own: they would delete each other's
    /// files.
    pub(in crate::config) fn validate(&self) -> Result<(), DataServerError> {
        let Self { wal, database, .. } = self;
        if is_same_dir(&wal.dir, &database.dir)? {
            return Err(DataServerError::DirectoryConflict {
                wal_dir: wal.dir.clone(),
                data_dir: database.dir.clone(),
            });
        }
        Ok(())
    }
}
