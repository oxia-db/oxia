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

//! The configuration that a data server is given, which can come from a file.

use std::path::{Path, PathBuf};

use super::Config;
use crate::error::ConfigError;

#[cfg(test)]
#[path = "test/dataserver.rs"]
mod tests;

/// The configuration of a data server, and where it comes from: a [`Config`], which never changes,
/// or a [file](Self::read), whose changes the server applies.
#[derive(Debug, Clone)]
pub struct DataServerConfig {
    config: Config,
    file: Option<ConfigFile>,
}

/// The file of a configuration: whoever follows it reads each version of it with [`Config::read`],
/// over the same flags.
#[derive(Debug, Clone)]
pub struct ConfigFile {
    /// Where the file is.
    pub path: PathBuf,
    /// What fills the keys that the file leaves out.
    pub flags: Config,
}

impl From<Config> for DataServerConfig {
    fn from(config: Config) -> Self {
        DataServerConfig { config, file: None }
    }
}

impl DataServerConfig {
    /// Reads the configuration from the file at `path`, over the `flags`, as [`Config::read`]. The
    /// server reads it again as it changes.
    ///
    /// # Errors
    ///
    /// Those of [`Config::read`].
    pub fn read(path: &Path, flags: Config) -> Result<Self, ConfigError> {
        Ok(DataServerConfig {
            config: Config::read(path, flags.clone())?,
            file: Some(ConfigFile {
                path: path.to_owned(),
                flags,
            }),
        })
    }

    /// The configuration, as it was read.
    #[must_use]
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// The file that the configuration comes from, if it does.
    #[must_use]
    pub fn file(&self) -> Option<&ConfigFile> {
        self.file.as_ref()
    }
}
