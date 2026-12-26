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

use oxia_yaml::null_as_default;
use serde::Deserialize;

use super::{DatabaseConfig, NotificationConfig, WalConfig};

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
    pub(super) fn merge(&mut self, other: Self) {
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
