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

use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use oxia_key::validation::validate_namespace;
use oxia_metrics::labels_for_shard;
use oxia_rt::Runtime;

use super::trimmer::Trimming;
use super::{CommitOffsetProvider, Options, TrimmerOptions, Wal, WalError};

/// The memory of the logs of a core by default: their caches share it.
pub const DEFAULT_MEMORY_LIMIT: usize = 64 * 1024 * 1024;

/// Where and how a [`Factory`] opens the logs of the shards, as
/// `FactoryOptions` in Go.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FactoryOptions {
    /// The directory of the logs: a shard's log is in
    /// `<base_dir>/<namespace>/shard-<shard>`.
    pub base_dir: PathBuf,
    /// How the logs write their segments. A segment size of zero is the
    /// default one. The memory limit is ignored: the factory splits
    /// [`memory_limit`](Self::memory_limit) between its logs.
    pub log: Options,
    /// How the logs are trimmed.
    pub trimmer: TrimmerOptions,
    /// The memory of the caches of the factory's logs, which run on one
    /// core: a log opens with this divided by the logs open then, itself
    /// included.
    pub memory_limit: usize,
}

impl Default for FactoryOptions {
    fn default() -> Self {
        FactoryOptions {
            base_dir: PathBuf::from("data/wal"),
            log: Options::default(),
            trimmer: TrimmerOptions::default(),
            memory_limit: DEFAULT_MEMORY_LIMIT,
        }
    }
}

/// Opens the log of each shard of a core, with its trimming, as the
/// `Factory` of the Go log.
#[derive(Debug)]
pub struct Factory {
    runtime: Runtime,
    options: FactoryOptions,
    open_logs: Rc<Cell<usize>>,
}

impl Factory {
    /// A factory of the logs in `options.base_dir`, on the core of `runtime`.
    #[must_use]
    pub fn new(runtime: Runtime, mut options: FactoryOptions) -> Self {
        if options.log.segment_size == 0 {
            options.log.segment_size = Options::default().segment_size;
        }
        Factory {
            runtime,
            options,
            open_logs: Rc::default(),
        }
    }

    /// Opens the log of `shard` of `namespace`, as `NewWal` in Go. `provider`
    /// gives the recovery and the trimming the commit offset, and flushes the
    /// database before the trimming removes segments.
    ///
    /// The log trims itself each time a segment fills up: the segments
    /// whose entries are all committed and older than the retention go, as
    /// Go's trimmer removes them every ten minutes.
    ///
    /// # Errors
    ///
    /// - [`WalError::InvalidNamespace`]: `namespace` can't name a directory.
    /// - Those of [`Wal::open`].
    pub async fn new_wal<P>(
        &self,
        namespace: &str,
        shard: i64,
        provider: P,
    ) -> Result<Rc<Wal>, WalError>
    where
        P: CommitOffsetProvider + 'static,
    {
        validate_namespace(namespace).map_err(|source| WalError::InvalidNamespace { source })?;
        let logs = self.open_logs.get() + 1;
        let options = Options {
            memory_limit: self.options.memory_limit / logs,
            ..self.options.log
        };
        let trimming = Trimming::new(provider, self.runtime.clone(), self.options.trimmer);
        let mut wal = Wal::open_with(
            &wal_path(&self.options.base_dir, namespace, shard),
            options,
            &labels_for_shard(namespace, shard),
            |builder, metrics| {
                let mut trimming = trimming;
                trimming.set_metrics(Rc::clone(metrics));
                let slot = trimming.slot();
                (builder.commit(trimming), Some(slot))
            },
        )
        .await?;
        wal.count_in(Rc::clone(&self.open_logs));
        Ok(Rc::new(wal))
    }
}

fn wal_path(base_dir: &Path, namespace: &str, shard: i64) -> PathBuf {
    base_dir.join(namespace).join(format!("shard-{shard}"))
}

#[cfg(test)]
#[path = "test/factory.rs"]
mod tests;
