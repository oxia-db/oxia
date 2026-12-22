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

use std::path::{Path, PathBuf};
use std::rc::Rc;

use oxia_key::validation::validate_namespace;
use oxia_metrics::labels_for_shard;
use oxia_rt::Runtime;
use roble::Fs;

use super::{CommitOffsetProvider, Options, Trimmer, TrimmerOptions, Wal, WalError};

/// Where and how a [`Factory`] opens the logs of the shards, as
/// `FactoryOptions` in Go.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FactoryOptions {
    /// The directory of the logs: a shard's log is in
    /// `<base_dir>/<namespace>/shard-<shard>`.
    pub base_dir: PathBuf,
    /// How the logs write their segments. A segment size of zero is the
    /// default one.
    pub log: Options,
    /// How the logs are trimmed.
    pub trimmer: TrimmerOptions,
}

impl Default for FactoryOptions {
    fn default() -> Self {
        FactoryOptions {
            base_dir: PathBuf::from("data/wal"),
            log: Options::default(),
            trimmer: TrimmerOptions::default(),
        }
    }
}

/// Opens the log of each shard of a data server, and starts its trimming, as
/// the `Factory` of the Go log.
#[derive(Debug)]
pub struct Factory<F: Fs> {
    fs: F,
    runtime: Runtime,
    options: FactoryOptions,
}

impl<F: Fs + 'static> Factory<F> {
    /// A factory of the logs in `options.base_dir`, on `fs`.
    pub fn new(fs: F, runtime: Runtime, mut options: FactoryOptions) -> Self {
        if options.log.segment_size == 0 {
            options.log.segment_size = Options::default().segment_size;
        }
        Factory {
            fs,
            runtime,
            options,
        }
    }

    /// Opens the log of `shard` of `namespace`, as `NewWal` in Go, and starts
    /// its [`Trimmer`], which [`Wal::close`] stops. `provider` gives the
    /// recovery and the trimming the commit offset, and flushes the database
    /// before the trimming removes segments.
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
    ) -> Result<Rc<Wal<F>>, WalError>
    where
        P: CommitOffsetProvider + 'static,
    {
        validate_namespace(namespace).map_err(|source| WalError::InvalidNamespace { source })?;
        let provider = Rc::new(provider);
        let commit_offset = {
            let provider = provider.clone();
            Rc::new(move || provider.commit_offset())
        };
        let wal = Rc::new(
            Wal::open(
                self.fs.clone(),
                self.runtime.clone(),
                &wal_path(&self.options.base_dir, namespace, shard),
                self.options.log,
                Some(commit_offset),
                &labels_for_shard(namespace, shard),
            )
            .await?,
        );
        let trimmer = Trimmer::start(
            wal.clone(),
            provider,
            self.runtime.clone(),
            self.options.trimmer,
        );
        wal.set_trimmer(trimmer);
        Ok(wal)
    }
}

fn wal_path(base_dir: &Path, namespace: &str, shard: i64) -> PathBuf {
    base_dir.join(namespace).join(format!("shard-{shard}"))
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "test/factory.rs"]
pub mod tests;
