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

//! The configuration that a data server is given, which can come from a file, and follows it.

use std::path::{Path, PathBuf};

use oxia_async::CancellationToken;
use oxia_file::watch_file;
use oxia_logging::reconfigure_logger;

use super::Config;
use crate::error::DataServerError;

#[cfg(test)]
#[path = "../test/config/dataserver.rs"]
mod tests;

/// The configuration of a data server, and where it comes from: a [`Config`], which never changes,
/// or a [file](Self::read), whose changes the server applies.
#[derive(Debug, Clone)]
pub struct DataServerConfig {
    config: Config,
    file: Option<ConfigFile>,
}

/// The file of a configuration.
#[derive(Debug, Clone)]
struct ConfigFile {
    path: PathBuf,
    /// What fills the keys that the file leaves out.
    flags: Config,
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
    pub fn read(path: &Path, flags: Config) -> Result<Self, DataServerError> {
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

    /// Follows the file of the configuration, if it comes from one, until `ctx` is cancelled, as Go's
    /// `backgroundHandleConfChange`, and applies what a server can while it runs: the level of the
    /// logs, which is the process's, so that two servers share it. An embedder that set a logger of
    /// its own keeps it. The rest applies once the server starts again, as a warning says.
    ///
    /// A change since the file was read counts too. A version of the file that is refused is left
    /// out, with a warning, and the server goes on with the one that it has.
    pub(crate) async fn follow(self, ctx: CancellationToken) {
        let Some(ConfigFile { path, flags }) = self.file else {
            return;
        };
        let started_with = self.config;
        let mut previous = started_with.clone();
        let on_change = || {
            let current = match Config::read(&path, flags.clone()) {
                Ok(current) if current == previous => return,
                Ok(current) => current,
                Err(error) => {
                    tracing::warn!(%error, "parse updated configuration file failed");
                    return;
                }
            };
            tracing::info!(?previous, ?current, "configuration file has changed.");
            let log = &current.observability.log;
            if reconfigure_logger(log) {
                tracing::info!(options = ?log, "reconfigured log options");
            }
            if needs_restart(&started_with, &current) {
                tracing::warn!(
                    "Some changes of the configuration apply only once the data server starts again"
                );
            }
            previous = current;
        };
        watch_file(ctx, &path, on_change).await;
    }
}

/// Whether `current` changes a key of `started_with` that a server can't apply while it runs.
fn needs_restart(started_with: &Config, current: &Config) -> bool {
    let mut applied = started_with.clone();
    applied
        .observability
        .log
        .clone_from(&current.observability.log);
    applied != *current
}
