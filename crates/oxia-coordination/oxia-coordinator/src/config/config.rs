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

use std::path::Path;

use oxia_yaml::{null_as_default, read_yaml};
use serde::Deserialize;

use super::{ClusterConfig, ControllerConfig, MetadataConfig, ObservabilityConfig, ServerConfig};
use crate::error::CoordinatorError;

#[cfg(test)]
#[path = "../test/config/config.rs"]
mod tests;

/// The configuration of a coordinator, as Go's `Options`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct Config {
    /// Where the cluster configuration was, by a deprecated key.
    #[serde(deserialize_with = "null_as_default")]
    pub cluster: ClusterConfig,
    /// The ports.
    #[serde(deserialize_with = "null_as_default")]
    pub server: ServerConfig,
    /// The connections to the data servers.
    #[serde(deserialize_with = "null_as_default")]
    pub controller: ControllerConfig,
    /// Where the cluster configuration and the cluster status are, and the name of the coordinator.
    #[serde(deserialize_with = "null_as_default")]
    pub metadata: MetadataConfig,
    /// The metrics and the logs.
    #[serde(deserialize_with = "null_as_default")]
    pub observability: ObservabilityConfig,
}

impl Config {
    /// Reads the configuration from the file at `path`, over the `flags`, which fill what the file
    /// leaves out, then [completes](Self::complete) it, as Go's `TryReadAndInitConf` does.
    ///
    /// # Errors
    ///
    /// If the file can't be read, isn't the YAML of a configuration, or if the configuration is
    /// refused.
    pub fn read(path: &Path, flags: Config) -> Result<Config, CoordinatorError> {
        let mut config: Config = read_yaml(path)?;
        config.merge(flags);
        config.complete()
    }

    /// The configuration with the default of each key that isn't set, once it is checked, as Go's
    /// `WithDefault` and `Validate`. A complete one stays as it is.
    ///
    /// # Errors
    ///
    /// If the configuration is refused.
    pub fn complete(mut self) -> Result<Config, CoordinatorError> {
        self.metadata.set_config_path(&self.cluster.config_path)?;
        self.server.fill_defaults();
        self.metadata.fill_defaults();
        self.observability.fill_defaults();
        self.metadata.validate()?;
        Ok(self)
    }

    /// Gives the keys that aren't set the values of `other`, such as those of the flags, as
    /// [`fill_unset`](oxia_yaml::fill_unset) does.
    fn merge(&mut self, other: Self) {
        let Self {
            cluster,
            server,
            controller,
            metadata,
            observability,
        } = other;
        self.cluster.merge(cluster);
        self.server.merge(server);
        self.controller.merge(controller);
        self.metadata.merge(metadata);
        self.observability.merge(observability);
    }
}
