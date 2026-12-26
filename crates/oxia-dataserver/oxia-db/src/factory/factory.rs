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

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::path::PathBuf;
use std::rc::Rc;

use oxia_key::compare::Encoder;
use oxia_key::validation::{KEYWORD_NAMESPACE_SNAPSHOTS, validate_namespace};
use oxia_rt::Runtime;
use roble::{Caches, DEFAULT_OPEN_TABLES, FileFs, Fs, Wal};

use super::FactoryConfig;
use crate::kvstore::{
    StoreEnv, generation_key, has_install_mark, remove_all, remove_install_mark, sync_replacement,
};
use crate::{Database, Db, DbError, SnapshotLoader, SplitRange};

/// Opens the databases of the shards of a data slot, which share one block cache, and has their
/// files.
#[derive(Debug)]
pub struct Factory<F: Fs = FileFs> {
    pub(crate) env: StoreEnv<F>,
    pub(crate) config: FactoryConfig,
    pub(crate) caches: Caches<F>,
    /// How the writes reach the log of a store: it has none, as the log of the shard holds them.
    /// The tests give it one, for a commit to fail, and to read its bytes.
    pub(crate) wal: Wal,
    /// Names the snapshots of the databases, across their reopens, so that a new
    /// one never takes the directory of one that a caller still holds.
    pub(crate) snapshot_counter: Rc<Cell<i64>>,
    /// The replacements of the database of each shard, by [`generation_key`].
    pub(crate) generations: Rc<RefCell<HashMap<String, u64>>>,
}

impl<F: Fs> Factory<F> {
    /// The databases in `fs`, whose tasks run on `runtime`, with `config`, whose empty fields take
    /// their defaults.
    pub fn new(fs: F, runtime: Runtime, mut config: FactoryConfig) -> Self {
        config.ensure_defaults();
        // The blocks only: unlike Pebble's, roble's memtables are not in the
        // block cache, which Go makes room for on top of the configured size
        let mut caches = Caches::new(DEFAULT_OPEN_TABLES, config.cache_size_mb << 20);
        if let Some(provider) = &config.meter_provider {
            caches = caches.meter_provider(&**provider, &[]);
        }
        Factory {
            env: StoreEnv { fs, runtime },
            config,
            caches,
            wal: Wal::Off,
            snapshot_counter: Rc::default(),
            generations: Rc::default(),
        }
    }

    /// Finishes the install of a snapshot as the database of `shard` of `namespace`, if there is
    /// one to finish: `remove_log` removes the log beside it, which is the one of the database that
    /// it replaced, and may hold entries that the snapshot doesn't know. No crash may bring that
    /// log back once it returns.
    ///
    /// The shard calls this before it [opens](Self::open) the database, and opens its log after it:
    /// a log that has entries of its own is never removed. If it fails, or stops, the next call
    /// starts over, or finds it done, which the open then makes durable.
    ///
    /// # Errors
    ///
    /// Those of `remove_log`, [`DbError::InvalidNamespace`], and [`DbError::Store`]: the filesystem
    /// failed.
    pub async fn finish_install<E: From<DbError>>(
        &self,
        namespace: &str,
        shard: i64,
        remove_log: impl AsyncFnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        validate_namespace(namespace).map_err(DbError::from)?;
        let (fs, dir) = (&self.env.fs, self.dir(namespace, shard));
        if !has_install_mark(fs, &dir).await.map_err(DbError::from)? {
            return Ok(());
        }
        // The install can have stopped before the snapshot was in its place for good: a crash would
        // bring the former database back, without its log
        let in_place = sync_replacement(fs, &self.staged_dir(shard), &dir).await;
        in_place.map_err(DbError::from)?;
        remove_log().await?;
        Ok(remove_install_mark(fs, &dir).await.map_err(DbError::from)?)
    }

    /// Opens the database of `shard` of `namespace`, which it creates if there is none, with the
    /// key sorting `key_sorting`, or with its own without one. A database of another sorting is
    /// converted to it. A conversion that stopped before it did is finished, or undone. An install
    /// that stopped before the snapshot was in its place is undone.
    ///
    /// # Errors
    ///
    /// - [`DbError::InvalidNamespace`]: `namespace` can't name a directory.
    /// - [`DbError::UnknownKeyEncoding`], [`DbError::LegacyEncoding`]: the key sorting of the
    ///   database isn't known.
    /// - [`DbError::Conversion`]: the conversion failed. The database is as it was, or converted.
    /// - [`DbError::UnfinishedInstall`]: the database is a snapshot whose install isn't
    ///   [finished](Self::finish_install).
    /// - [`DbError::UnsupportedFeatures`]: the database enabled a feature that this binary doesn't
    ///   support.
    /// - Those of the store, and those of a record that is damaged.
    pub async fn open(
        &self,
        namespace: &str,
        shard: i64,
        key_sorting: Option<Encoder>,
    ) -> Result<Db<F>, DbError> {
        Db::open(self, namespace, shard, key_sorting).await
    }

    /// Loads a snapshot to take the place of the database of `shard` of `namespace`, as Go's
    /// `NewSnapshotLoader`. The database can be open while the snapshot loads, but not as it
    /// [takes its place](SnapshotLoader::complete). The install is then to be
    /// [finished](Self::finish_install). The snapshot of a parent is to be
    /// [split](Self::split_snapshot) first.
    ///
    /// # Errors
    ///
    /// - [`DbError::InvalidNamespace`]: `namespace` can't name a directory.
    /// - [`DbError::Store`]: the filesystem failed.
    pub async fn load_snapshot(
        &self,
        namespace: &str,
        shard: i64,
    ) -> Result<SnapshotLoader<F>, DbError> {
        validate_namespace(namespace)?;
        SnapshotLoader::new(
            self.env.fs.clone(),
            &self.config.data_dir,
            self.dir(namespace, shard),
            self.staged_dir(shard),
            Rc::clone(&self.generations),
            generation_key(namespace, shard),
        )
        .await
    }

    /// Makes the snapshot that is loaded for `shard` of `namespace`, one of a parent, the one of its
    /// split child of `range`: it keeps the records of the range. The child does it once the loader
    /// has the snapshot [whole](SnapshotLoader::finish), and before the snapshot
    /// [takes its place](SnapshotLoader::complete): so a member of the child never has the records
    /// of the other one for its own, wherever this stops. `timestamp` is in milliseconds since the
    /// epoch.
    ///
    /// If the term of the parent, which the snapshot records, pins
    /// `FEATURE_SPLIT_DEFERRED_FILTER`, the child holds the other records until its leader proposes
    /// the steps that delete them ([`is_split_pending`](crate::DatabaseReader::is_split_pending)).
    /// Without it, this deletes them.
    ///
    /// # Errors
    ///
    /// Those of the store, and those of a record that is damaged. The snapshot is then of no use.
    pub async fn split_snapshot(
        &self,
        namespace: &str,
        shard: i64,
        range: &SplitRange,
        timestamp: u64,
    ) -> Result<(), DbError> {
        let staged = self.new_staged_kv(namespace, shard, self.staged_dir(shard));
        let mut db = Db::in_store(staged.await?, self, namespace, shard).await?;
        let split = db.keep_range(range, timestamp).await;
        let closed = db.close().await;
        split.and(closed)
    }

    /// Removes the snapshots that a previous run of the server left of `shard`: the files of each,
    /// those that it was installing too. Their directories stay, empty, as roble's filesystem
    /// removes none; a snapshot takes one that holds no file. The shard calls it once, before it
    /// opens its database. Go's factory removes those of every shard when it opens.
    ///
    /// # Errors
    ///
    /// [`DbError::Store`]: the filesystem failed to remove them.
    pub async fn remove_snapshots(&self, shard: i64) -> Result<(), DbError> {
        Ok(remove_all(&self.env.fs, &self.snapshots_dir(shard)).await?)
    }

    /// The directory of the database of `shard` of `namespace`, which must name one: the open
    /// checks it.
    pub fn dir(&self, namespace: &str, shard: i64) -> PathBuf {
        self.config
            .data_dir
            .join(namespace)
            .join(format!("shard-{shard}"))
    }

    /// Counts the replacements of the database of `shard` of `namespace` since the factory was
    /// made, as Go's `DatabaseGeneration`: the snapshots loaded in its place, and its deletions. A
    /// caller that took a checkpoint compares it to tell whether the database on disk is still the
    /// one of the checkpoint.
    pub fn generation(&self, namespace: &str, shard: i64) -> u64 {
        let generations = self.generations.borrow();
        generations
            .get(&generation_key(namespace, shard))
            .copied()
            .unwrap_or(0)
    }

    /// The directory of the snapshots of a shard: those taken of its database, and
    /// the one being installed.
    pub(crate) fn snapshots_dir(&self, shard: i64) -> PathBuf {
        self.config
            .data_dir
            .join(KEYWORD_NAMESPACE_SNAPSHOTS)
            .join(format!("shard-{shard}"))
    }

    /// The directory of the snapshot being installed of a shard, until it takes the place of its
    /// database.
    pub(crate) fn staged_dir(&self, shard: i64) -> PathBuf {
        self.snapshots_dir(shard).join("install")
    }
}

#[cfg(test)]
#[path = "../test/factory/factory.rs"]
mod tests;
