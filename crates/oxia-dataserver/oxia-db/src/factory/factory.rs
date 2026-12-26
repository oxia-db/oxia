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

//! The factory of the databases of a data slot.

use std::path::PathBuf;

use oxia_key::compare::Encoder;
use oxia_rt::Runtime;
use roble::{Caches, DEFAULT_OPEN_TABLES, FileFs, Fs, Wal};

use super::FactoryConfig;
use crate::kvstore::StoreEnv;
use crate::{Db, DbError};

/// Opens the databases of the shards of a data slot, which share one block cache, and has their
/// files.
#[derive(Debug)]
pub struct Factory<F: Fs = FileFs> {
    pub(crate) env: StoreEnv<F>,
    pub(crate) config: FactoryConfig,
    pub(crate) caches: Caches<F>,
    /// How the writes reach the log of a store: it has none, as the log of the shard holds them.
    /// The tests give it one, for a commit to fail.
    pub(crate) wal: Wal,
}

impl<F: Fs> Factory<F> {
    /// The databases in `fs`, whose tasks run on `runtime`, with `config`, whose empty fields take
    /// their defaults.
    pub fn new(fs: F, runtime: Runtime, mut config: FactoryConfig) -> Self {
        config.ensure_defaults();
        // The blocks only: unlike Pebble's, roble's memtables are not in the
        // block cache, which Go makes room for on top of the configured size
        let caches = Caches::new(DEFAULT_OPEN_TABLES, config.cache_size_mb << 20);
        Factory {
            env: StoreEnv { fs, runtime },
            config,
            caches,
            wal: Wal::Off,
        }
    }

    /// Opens the database of `shard` of `namespace`, which it creates if there is none, with the
    /// key sorting `key_sorting`, or with its own without one. A database of another sorting is
    /// converted to it. A conversion that stopped before it did is finished, or undone.
    ///
    /// # Errors
    ///
    /// - [`DbError::InvalidNamespace`]: `namespace` can't name a directory.
    /// - [`DbError::UnknownKeyEncoding`], [`DbError::LegacyEncoding`]: the key sorting of the
    ///   database isn't known.
    /// - [`DbError::Conversion`]: the conversion failed. The database is as it was, or converted.
    /// - Those of the store, and those of a record that is damaged.
    pub async fn open(
        &self,
        namespace: &str,
        shard: i64,
        key_sorting: Option<Encoder>,
    ) -> Result<Db<F>, DbError> {
        Db::open(self, namespace, shard, key_sorting).await
    }

    /// The directory of the database of `shard` of `namespace`, which must name one: the open
    /// checks it.
    pub fn dir(&self, namespace: &str, shard: i64) -> PathBuf {
        self.config
            .data_dir
            .join(namespace)
            .join(format!("shard-{shard}"))
    }
}

#[cfg(test)]
#[path = "../test/factory/factory.rs"]
mod tests;
