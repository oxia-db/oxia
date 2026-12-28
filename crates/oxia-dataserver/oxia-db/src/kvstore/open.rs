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

//! What the stores run on, and how one opens.

use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::rc::Rc;

use opentelemetry::KeyValue;
use oxia_key::compare::Encoder;
use oxia_key::validation::validate_namespace;
use oxia_metrics::{
    Unit, labels_for_shard, new_bytes_histogram, new_count_histogram, new_counter,
    new_latency_histogram,
};
use oxia_rt::spawn;
use roble::{Fs, Options};

use super::delete::finish_delete;
use super::formats::{self, DbConversion};
use super::has_install_mark;
use super::kv::Kv;
use crate::{DbError, Factory};

const L0_COMPACTION_THRESHOLD: u64 = 2;

/// What the stores of a slot run on: a filesystem, and the thread of the slot,
/// which runs their tasks, such as their flushes and compactions.
#[derive(Clone, Debug)]
pub(crate) struct StoreEnv<F: Fs> {
    pub(crate) fs: F,
}

impl<F: Fs> roble::Env for StoreEnv<F> {
    type Fs = F;

    fn fs(&self) -> &F {
        &self.fs
    }

    /// Runs `task`, which the store that starts it owns, so no `Tasks` of ours has it: roble counts
    /// the tasks of a store, and has them end as it closes, or is destroyed, once the flush or the
    /// merge in progress is done. The close returns after they have ended. So every store is closed
    /// or destroyed, and never only dropped, which stops its tasks, but waits for none.
    fn spawn(&self, task: impl Future<Output = ()> + 'static) {
        spawn(task).detach();
    }
}

impl<F: Fs> Factory<F> {
    /// Opens the store of a shard, which it creates if there is none, with the
    /// key encoding `key_sorting`, or with its own when that is `None`, as
    /// Go's `NewKV`. A store in another encoding is converted to it, and a
    /// conversion, or the installation of a snapshot, that stopped before it
    /// did is finished or undone (`formats`).
    ///
    /// # Errors
    ///
    /// - [`DbError::InvalidNamespace`]: `namespace` can't name a directory.
    /// - [`DbError::UnknownKeyEncoding`]: no key sorting is asked for, and the
    ///   marker of the store names no encoding.
    /// - [`DbError::LegacyEncoding`]: the store has no marker.
    /// - [`DbError::Conversion`]: the conversion failed. The store is left as
    ///   it was, or converted with its backup left for the next open to
    ///   remove.
    /// - [`DbError::UnfinishedInstall`]: the store is a snapshot whose install
    ///   isn't [finished](Factory::finish_install).
    /// - [`DbError::Open`]: the marker or the store couldn't be opened.
    pub(crate) async fn new_kv(
        &self,
        namespace: &str,
        shard: i64,
        key_sorting: Option<Encoder>,
    ) -> Result<Kv<F>, DbError> {
        validate_namespace(namespace)?;
        let (dir, staged_dir) = (self.dir(namespace, shard), self.staged_dir(shard));
        let conversion = DbConversion::new(&self.env, &self.caches, &dir, &staged_dir);
        conversion.restore_backup().await?;
        let failed = |source| DbError::Open {
            dir: dir.clone(),
            source,
        };
        // What a removal that stopped left isn't a store
        let finished = finish_delete(&self.env.fs, &dir).await;
        finished.map_err(failed)?;
        // Before a conversion, whose copy doesn't have the mark
        if has_install_mark(&self.env.fs, &dir).await.map_err(failed)? {
            return Err(DbError::UnfinishedInstall { dir });
        }
        let encoder = formats::key_encoder(&self.env.fs, &dir, key_sorting).await?;
        conversion.check_convert_db(encoder).await?;
        let made = make_dir_durably(&self.env.fs, &self.config.data_dir, &dir).await;
        made.map_err(failed)?;
        let marked = formats::create_marker(&self.env.fs, &dir, encoder).await;
        marked.map_err(failed)?;
        let mut options = Options::new().create_if_missing(true);
        if let Some(provider) = &self.config.meter_provider {
            // The labels of Go's `metric.LabelsForShard`
            options = options.meter_provider(&**provider).metric_attributes(&[
                KeyValue::new("oxia_namespace", namespace.to_owned()),
                KeyValue::new("shard", shard),
            ]);
        }
        self.open_kv(namespace, shard, dir, encoder, options).await
    }

    /// Opens the store of a snapshot that waits in `staged_dir` to be that of a
    /// shard, in its own encoding. The store of the shard, which can be open,
    /// alone gives the store's metrics.
    ///
    /// # Errors
    ///
    /// [`DbError::UnknownKeyEncoding`] and [`DbError::Open`], as
    /// [`new_kv`](Self::new_kv).
    pub(crate) async fn new_staged_kv(
        &self,
        namespace: &str,
        shard: i64,
        staged_dir: PathBuf,
    ) -> Result<Kv<F>, DbError> {
        let encoder = formats::key_encoder(&self.env.fs, &staged_dir, None).await?;
        self.open_kv(namespace, shard, staged_dir, encoder, Options::new())
            .await
    }

    /// Opens the store in `dir`, for `shard` of `namespace`, whose keys `encoder`
    /// encoded, with `options` and those that all the stores have.
    async fn open_kv(
        &self,
        namespace: &str,
        shard: i64,
        dir: PathBuf,
        encoder: Encoder,
        options: Options<F>,
    ) -> Result<Kv<F>, DbError> {
        let options = options
            .caches(self.caches.clone())
            .wal(self.wal)
            .l0_compaction_threshold(L0_COMPACTION_THRESHOLD);
        let labels = labels_for_shard(namespace, shard);
        match roble::open_with(&self.env, &dir, options).await {
            Ok(db) => Ok(Kv {
                db,
                encoder,
                fs: self.env.fs.clone(),
                snapshots_dir: self.snapshots_dir(shard),
                snapshot_counter: Rc::clone(&self.snapshot_counter),
                dir,
                batch_commit_latency: new_latency_histogram(
                    "oxia_server_kv_batch_commit_latency",
                    "The latency for committing a batch into the database",
                    &labels,
                ),
                read_latency: new_latency_histogram(
                    "oxia_server_kv_read_latency",
                    "The latency for reading a value from the database",
                    &labels,
                ),
                write_bytes: new_counter(
                    "oxia_server_kv_write",
                    "The amount of bytes written into the database",
                    Unit::BYTES,
                    &labels,
                ),
                write_count: new_counter(
                    "oxia_server_kv_write_ops_count",
                    "The amount of write operations",
                    Unit::NONE,
                    &labels,
                ),
                read_bytes: new_counter(
                    "oxia_server_kv_read",
                    "The amount of bytes read from the database",
                    Unit::BYTES,
                    &labels,
                ),
                read_count: new_counter(
                    "oxia_server_kv_read_ops_count",
                    "The amount of read operations",
                    Unit::NONE,
                    &labels,
                ),
                write_errors: new_counter(
                    "oxia_server_kv_write_errors_count",
                    "The count of write operations errors",
                    Unit::NONE,
                    &labels,
                ),
                read_errors: new_counter(
                    "oxia_server_kv_read_errors_count",
                    "The count of read operations errors",
                    Unit::NONE,
                    &labels,
                ),
                batch_size_histo: new_bytes_histogram(
                    "oxia_server_kv_batch_size",
                    "The size in bytes for a given batch",
                    &labels,
                ),
                batch_count_histo: new_count_histogram(
                    "oxia_server_kv_batch_count",
                    "The number of operations in a given batch",
                    &labels,
                ),
            }),
            Err(source) => Err(DbError::Open { dir, source }),
        }
    }
}

/// Removes the files in `dir` and in the directories under it, as Go's
/// `RemoveAll` does with the directory: roble's filesystem removes no
/// directory, and those left are empty.
pub(crate) fn remove_all<'a, F: Fs>(
    fs: &'a F,
    dir: &'a Path,
) -> Pin<Box<dyn Future<Output = roble::Result<()>> + 'a>> {
    Box::pin(async move {
        let entries = match fs.list(dir).await {
            Ok(entries) => entries,
            Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        for entry in entries {
            let path = dir.join(&entry.name);
            if entry.is_dir {
                remove_all(fs, &path).await?;
            } else {
                fs.remove(&path).await?;
            }
        }
        Ok(())
    })
}

/// Makes `dir`, a directory in `data_dir`, with those of its parents that are missing, and syncs those that hold them,
/// as Pebble's `mkdirAllAndSyncParents`. roble syncs what a store has in its directory, but not the name of the
/// directory: a power loss could take the store whole, with the term that it recorded.
///
/// What was there already is synced too, up to `data_dir`: whoever made it may have died before it did.
pub(super) async fn make_dir_durably<F: Fs>(
    fs: &F,
    data_dir: &Path,
    dir: &Path,
) -> roble::Result<()> {
    let mut parents = Vec::new();
    for parent in dir.ancestors().skip(1) {
        // The one that holds a relative path
        let is_current = parent.as_os_str().is_empty();
        parents.push(if is_current { Path::new(".") } else { parent });
        if !data_dir.starts_with(parent) {
            continue;
        }
        match fs.list(parent).await {
            Ok(_) => break,
            Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    fs.mkdir_all(dir).await?;
    for parent in parents {
        fs.sync_dir(parent).await?;
    }
    Ok(())
}
