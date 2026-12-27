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

//! What the server does as the file of its configuration changes.

use oxia_async::CancellationToken;
use oxia_file::watch_file;
use oxia_logging::reconfigure_logger;

use crate::config::{Config, ConfigFile};

#[cfg(test)]
#[path = "../../test/slot/ctl/config_file.rs"]
mod tests;

/// Follows `file`, which `started_with` was read from, until `ctx` is cancelled, as Go's
/// `backgroundHandleConfChange`, and applies what a server can while it runs: the level of the
/// logs, which is the process's, so that two servers share it. An embedder that set a logger of
/// its own keeps it. The rest applies once the server starts again, as a warning says.
///
/// A change since the file was read counts too. A version of the file that is refused is left
/// out, with a warning, and the server goes on with the one that it has.
pub(super) async fn follow_config_file(
    ctx: CancellationToken,
    file: ConfigFile,
    started_with: Config,
) {
    let ConfigFile { path, flags } = file;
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

/// Whether `current` changes a key of `started_with` that a server can't apply while it runs.
fn needs_restart(started_with: &Config, current: &Config) -> bool {
    let mut applied = started_with.clone();
    applied
        .observability
        .log
        .clone_from(&current.observability.log);
    applied != *current
}
