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

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use std::{fmt, io};

use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider;
use oxia_key::compare::Encoder;
use oxia_key::validation::{KEYWORD_NAMESPACE_SNAPSHOTS, validate_namespace};
use oxia_metrics::{
    Unit, labels_for_shard, new_bytes_histogram, new_count_histogram, new_counter,
    new_latency_histogram,
};
use oxia_rt::Runtime;
use roble::{Caches, DEFAULT_OPEN_TABLES, FileFs, Fs, Options, Wal};

use super::kv::Kv;
#[cfg(doc)]
use super::write_batch::WriteBatch;
use crate::DbError;
#[cfg(doc)]
use crate::kvstore::Snapshot;
use crate::kvstore::formats;
use crate::kvstore::formats::DbConversion;

const L0_COMPACTION_THRESHOLD: u64 = 2;

/// The directory of the stores when the options give none.
const DEFAULT_DATA_DIR: &str = "data";

/// The size of the block cache when the options give none, in MiB.
const DEFAULT_CACHE_SIZE_MB: usize = 100;

/// The largest chunk of a file of a [`Snapshot`], in bytes, as Go's
/// `MaxSnapshotChunkSize`.
pub const MAX_SNAPSHOT_CHUNK_SIZE: u64 = 1024 * 1024;

/// How long a database keeps its notification batches when the factory is
/// given no retention, as the default of Go's `storage.notification.retention`.
pub const DEFAULT_NOTIFICATIONS_RETENTION: Duration = Duration::from_secs(60 * 60);

/// The failpoint, compio-sim's `buggify!`, that fails [`WriteBatch::get`] with an
/// I/O error of the [`io::ErrorKind`] that a test forces, as the failpoint of the same name fails the get of a
/// batch of Pebble in Go.
pub const BATCH_GET_NEW_ITER: &str = "batchGet.newIter";

/// What the stores of a core run on: a filesystem, and the core's runtime,
/// which runs their flushes and compactions.
#[derive(Clone, Debug)]
pub struct StoreEnv<F: Fs = FileFs> {
    pub(in crate::kvstore) fs: F,
    pub(in crate::kvstore) runtime: Runtime,
}

impl<F: Fs> StoreEnv<F> {
    /// The stores of the core of `runtime`, in `fs`.
    pub fn new(fs: F, runtime: Runtime) -> Self {
        StoreEnv { fs, runtime }
    }
}

impl<F: Fs> roble::Env for StoreEnv<F> {
    type Fs = F;

    fn fs(&self) -> &F {
        &self.fs
    }

    fn spawn(&self, task: impl Future<Output = ()> + 'static) {
        self.runtime.spawn(task).detach();
    }
}

/// How a [`Factory`] opens the stores.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FactoryOptions {
    /// The directory of the stores: the store of a shard is in
    /// `<data_dir>/<namespace>/shard-<id>`.
    pub data_dir: PathBuf,
    /// The size of the block cache that the stores share, in MiB.
    pub cache_size_mb: usize,
    /// Whether the stores keep a log of their writes. The data server's own
    /// log holds the writes, so it opens them without.
    pub use_wal: bool,
    /// Whether a commit syncs the store's log before it returns.
    pub sync_data: bool,
}

/// The defaults of Go's `DefaultFactoryOptions`.
impl Default for FactoryOptions {
    fn default() -> Self {
        FactoryOptions {
            data_dir: PathBuf::from(DEFAULT_DATA_DIR),
            cache_size_mb: DEFAULT_CACHE_SIZE_MB,
            use_wal: true,
            sync_data: true,
        }
    }
}

impl FactoryOptions {
    /// Sets the directory and the cache size, when they are empty or zero, to
    /// their defaults.
    pub fn ensure_defaults(&mut self) {
        if self.data_dir.as_os_str().is_empty() {
            self.data_dir = PathBuf::from(DEFAULT_DATA_DIR);
        }
        if self.cache_size_mb == 0 {
            self.cache_size_mb = DEFAULT_CACHE_SIZE_MB;
        }
    }

    /// How the writes reach the store's log. Without a log, there is nothing
    /// to sync.
    pub(super) fn wal(&self) -> Wal {
        match (self.use_wal, self.sync_data) {
            (false, _) => Wal::Off,
            (true, false) => Wal::Buffered,
            (true, true) => Wal::Synced,
        }
    }
}

/// Opens the stores of the shards of a core, which share one block cache.
pub struct Factory<F: Fs = FileFs> {
    pub(in crate::kvstore) env: StoreEnv<F>,
    pub(in crate::kvstore) options: FactoryOptions,
    pub(super) caches: Caches<F>,
    /// What the stores export their metrics through. Without one, they record
    /// none, and read no clock for them.
    meter_provider: Option<Arc<dyn MeterProvider + Send + Sync>>,
    /// How long the databases opened on the stores keep their notification
    /// batches, as the retention that Go gives `NewDB`.
    pub(crate) notifications_retention: Duration,
    /// Names the snapshots of the stores, across their reopens, so that a new
    /// one never takes the directory of one that a caller still holds.
    snapshot_counter: Rc<Cell<i64>>,
    /// The replacements of the store of each shard, by [`generation_key`].
    pub(super) generations: Rc<RefCell<HashMap<String, u64>>>,
}

impl<F: Fs> Factory<F> {
    /// A factory of stores on `env`, with `options`, whose empty fields take
    /// their defaults.
    pub fn new(env: StoreEnv<F>, mut options: FactoryOptions) -> Self {
        options.ensure_defaults();
        // The blocks only: unlike Pebble's, roble's memtables are not in the
        // block cache, which Go makes room for on top of the configured size
        let caches = Caches::new(DEFAULT_OPEN_TABLES, options.cache_size_mb << 20);
        Factory {
            env,
            options,
            caches,
            meter_provider: None,
            notifications_retention: DEFAULT_NOTIFICATIONS_RETENTION,
            snapshot_counter: Rc::default(),
            generations: Rc::default(),
        }
    }

    /// Exports roble's metrics through `provider` (D21): those of each store,
    /// with the labels that Go gives the metrics of a shard, and those of the
    /// cache that the stores share, without labels, so that the caches of the
    /// cores add up.
    ///
    /// roble records them with nanometer, which exports a metric through the
    /// first provider in the process that it was created with: the factories
    /// of a process have to share one. Only the counters and the up-down
    /// counters go through the provider: the histograms, the latencies among
    /// them, go out through `nanometer::Producer`, which the caller registers
    /// on its reader. Without it, they are recorded and not exported.
    #[must_use]
    pub fn meter_provider(mut self, provider: Arc<dyn MeterProvider + Send + Sync>) -> Self {
        self.caches = self.caches.meter_provider(&*provider, &[]);
        self.meter_provider = Some(provider);
        self
    }

    /// Sets how long the databases opened on the stores keep their
    /// notification batches, [`DEFAULT_NOTIFICATIONS_RETENTION`] otherwise:
    /// each one trims those past it, every tenth of it, within 500 ms and 5
    /// minutes.
    #[must_use]
    pub fn notifications_retention(mut self, retention: Duration) -> Self {
        self.notifications_retention = retention;
        self
    }

    /// What the stores run on.
    pub fn env(&self) -> &StoreEnv<F> {
        &self.env
    }

    /// The directory of the store of a shard. The namespace must have passed
    /// [`validate_namespace`], which keeps the directory inside the data
    /// directory.
    pub fn database_dir(&self, namespace: &str, shard: i64) -> PathBuf {
        self.options
            .data_dir
            .join(namespace)
            .join(format!("shard-{shard}"))
    }

    /// The directory of the snapshots of a shard: those taken of its store, and
    /// the one being installed.
    pub(super) fn snapshots_dir(&self, shard: i64) -> PathBuf {
        self.options
            .data_dir
            .join(KEYWORD_NAMESPACE_SNAPSHOTS)
            .join(format!("shard-{shard}"))
    }

    /// Counts the replacements of the store of `shard` of `namespace` since
    /// the factory was made, as Go's `DatabaseGeneration`: a snapshot loader
    /// made for it, or its deletion. A caller that took a checkpoint compares
    /// it to tell whether the store on disk is still the one it checkpointed.
    pub fn database_generation(&self, namespace: &str, shard: i64) -> u64 {
        let generations = self.generations.borrow();
        generations
            .get(&generation_key(namespace, shard))
            .copied()
            .unwrap_or(0)
    }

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
    /// - [`DbError::Open`]: the marker or the store couldn't be opened.
    pub async fn new_kv(
        &self,
        namespace: &str,
        shard: i64,
        key_sorting: Option<Encoder>,
    ) -> Result<Kv<F>, DbError> {
        validate_namespace(namespace)?;
        let dir = self.database_dir(namespace, shard);
        let conversion = DbConversion::new(&self.env, &self.caches, &dir);
        conversion.restore_backup().await?;
        let encoder = formats::key_encoder(&self.env.fs, &dir, key_sorting).await?;
        conversion.check_convert_db(encoder).await?;
        formats::create_marker(&self.env.fs, &dir, encoder)
            .await
            .map_err(|source| DbError::Open {
                dir: dir.clone(),
                source,
            })?;
        let mut options = Options::new()
            .caches(self.caches.clone())
            .wal(self.options.wal())
            .l0_compaction_threshold(L0_COMPACTION_THRESHOLD)
            .create_if_missing(true);
        if let Some(provider) = &self.meter_provider {
            // The labels of Go's `metric.LabelsForShard`
            options = options.meter_provider(&**provider).metric_attributes(&[
                KeyValue::new("oxia_namespace", namespace.to_owned()),
                KeyValue::new("shard", shard),
            ]);
        }
        let labels = labels_for_shard(namespace, shard);
        match roble::open_with(&self.env, &dir, options).await {
            Ok(db) => Ok(Kv {
                db,
                encoder,
                fs: self.env.fs.clone(),
                snapshots_dir: self.snapshots_dir(shard),
                snapshot_counter: Rc::clone(&self.snapshot_counter),
                generations: Rc::clone(&self.generations),
                generation_key: generation_key(namespace, shard),
                dir,
                runtime: self.env.runtime.clone(),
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

/// Removes the snapshots that a previous run of the server left in
/// `data_dir`, the directory of the stores, as Go's factory does when it
/// opens: the files of each, those that it was installing too. Their
/// directories stay, empty, as roble's filesystem removes none; a snapshot
/// takes one that holds no file. The server calls it once, before its cores
/// open their factories, and the cores share the directory of the snapshots.
///
/// # Errors
///
/// The filesystem failed to remove them.
pub async fn cleanup_snapshots<F: Fs>(fs: &F, data_dir: &Path) -> roble::Result<()> {
    remove_all(fs, &data_dir.join(KEYWORD_NAMESPACE_SNAPSHOTS)).await
}

// Written out rather than derived: a meter provider has nothing worth printing
// but whether there is one.
impl<F: Fs + fmt::Debug> fmt::Debug for Factory<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Factory")
            .field("env", &self.env)
            .field("options", &self.options)
            .field("caches", &self.caches)
            .field("metered", &self.meter_provider.is_some())
            .finish()
    }
}

/// Records that the store of the shard of `key` is being replaced or deleted.
pub(super) fn database_replaced(generations: &RefCell<HashMap<String, u64>>, key: &str) {
    *generations.borrow_mut().entry(key.to_owned()).or_default() += 1;
}

/// The key of the generations of the store of `shard` of `namespace`.
pub(super) fn generation_key(namespace: &str, shard: i64) -> String {
    format!("{namespace}/{shard}")
}

/// Removes the files in `dir` and in the directories under it, as Go's
/// `RemoveAll` does with the directory: roble's filesystem removes no
/// directory, and those left are empty.
pub(in crate::kvstore) fn remove_all<'a, F: Fs>(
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
