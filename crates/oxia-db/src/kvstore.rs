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

//! The store of a shard's records, as `oxiad/dataserver/database/kvstore` is
//! in Go, on roble where Go has Pebble (`docs/rust/2-architecture.md` §5).
//!
//! It encodes the keys, so that the store sorts them in the order of the
//! shard's key sorting (`oxia_compare`), and keeps the internal keys
//! out of the reads that don't ask for them. A [`Factory`] opens the stores of
//! the shards of a core, which share one block cache.
//!
//! roble's defaults are the options that Go gives Pebble: 4 MiB memtables,
//! 16 KiB blocks with a bloom filter of 10 bits per key, L0 uncompressed and
//! Snappy below, and the format of `FormatVirtualSSTables`. L0 is compacted
//! from two sublevels, where Pebble's score of L0, twice its depth over
//! `L0CompactionThreshold` (4), reaches one.
//!
//! A [`Snapshot`] is a checkpoint of a store that a leader sends to a follower
//! chunk by chunk, and a [`SnapshotLoader`] installs it in place of the
//! follower's store, as Go's do.
//!
//! A store whose key encoding isn't the one asked for is converted to it when
//! it opens (`formats`).
//!
//! A store records Oxia's own metrics, `oxia_server_kv_*`, next to roble's
//! (D21), which a factory exports when it is given a meter provider.

use std::cell::{Cell, RefCell};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::future::Future;
use std::ops::Bound;
use std::path::{Component, Path, PathBuf};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use std::{fmt, io};

pub(crate) use crate::{formats, snapshot};
use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider;
use oxia_compare::{Encoder, PrefixRanges};
use oxia_constant::INTERNAL_KEY_PREFIX;
use oxia_crc::Checksum;
use oxia_failpoint as failpoint;
use oxia_metric::{
    Counter, Histogram, LatencyHistogram, Unit, labels_for_shard, new_bytes_histogram,
    new_count_histogram, new_counter, new_latency_histogram,
};
use oxia_runtime::Runtime;
use oxia_validation::{KEYWORD_NAMESPACE_SNAPSHOTS, validate_namespace};
use roble::{
    Caches, DEFAULT_OPEN_TABLES, Db, Disk, FileFs, Fs, IndexedBatch, Options, Scan, Wal, WriteBuf,
};

pub use roble::Comparison;

pub(crate) use super::DbError;
use crate::formats::DbConversion;

pub use crate::snapshot::{Snapshot, SnapshotChunk};
pub use crate::snapshot_reader::{SnapshotReader, open_snapshot_reader};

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

/// The failpoint that fails [`WriteBatch::get`] with an I/O error of its
/// [`io::ErrorKind`], as the failpoint of the same name fails the get of a
/// batch of Pebble in Go.
pub const BATCH_GET_NEW_ITER: &str = "batchGet.newIter";

/// What the stores of a core run on: a filesystem, and the core's runtime,
/// which runs their flushes and compactions.
#[derive(Clone, Debug)]
pub struct StoreEnv<F: Fs = FileFs> {
    pub(crate) fs: F,
    pub(crate) runtime: Runtime,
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
    fn wal(&self) -> Wal {
        match (self.use_wal, self.sync_data) {
            (false, _) => Wal::Off,
            (true, false) => Wal::Buffered,
            (true, true) => Wal::Synced,
        }
    }
}

/// Opens the stores of the shards of a core, which share one block cache.
pub struct Factory<F: Fs = FileFs> {
    pub(crate) env: StoreEnv<F>,
    pub(crate) options: FactoryOptions,
    caches: Caches<F>,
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
    generations: Rc<RefCell<HashMap<String, u64>>>,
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
    /// conversion that stopped before it did is finished or undone
    /// (`formats`).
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
        let encoder = formats::get_key_encoder(&self.env.fs, &dir, key_sorting).await?;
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
                snapshots_dir: self
                    .options
                    .data_dir
                    .join(KEYWORD_NAMESPACE_SNAPSHOTS)
                    .join(format!("shard-{shard}")),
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
/// opens: the files of each. Their directories stay, empty, as roble's
/// filesystem removes none; a snapshot takes one that holds no file. The
/// server calls it once, before its cores open their factories, and the cores
/// share the directory of the snapshots.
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

/// Which keys a read returns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IteratorOpts {
    /// Whether the internal keys are returned, the keys that Oxia keeps for
    /// itself.
    pub include_internal_keys: bool,
    /// Whether a range scan returns the key of its upper bound. An empty upper
    /// bound is then the empty key, rather than no bound.
    pub include_upper_bound: bool,
}

impl IteratorOpts {
    /// The regular keys only.
    pub const NO_INTERNAL_KEYS: IteratorOpts = IteratorOpts {
        include_internal_keys: false,
        include_upper_bound: false,
    };

    /// The internal keys too.
    pub const SHOW_INTERNAL_KEYS: IteratorOpts = IteratorOpts {
        include_internal_keys: true,
        include_upper_bound: false,
    };
}

/// The store of a shard, open.
#[derive(Debug)]
pub struct Kv<F: Fs = FileFs> {
    pub(crate) db: Db<F>,
    encoder: Encoder,
    pub(crate) fs: F,
    pub(crate) dir: PathBuf,
    pub(crate) snapshots_dir: PathBuf,
    pub(crate) snapshot_counter: Rc<Cell<i64>>,
    generations: Rc<RefCell<HashMap<String, u64>>>,
    generation_key: String,
    runtime: Runtime,
    batch_commit_latency: LatencyHistogram,
    read_latency: LatencyHistogram,
    write_bytes: Counter,
    write_count: Counter,
    read_bytes: Counter,
    read_count: Counter,
    write_errors: Counter,
    read_errors: Counter,
    batch_size_histo: Histogram,
    batch_count_histo: Histogram,
}

impl<F: Fs> Kv<F> {
    /// The encoding of the keys in the store.
    pub fn encoder(&self) -> Encoder {
        self.encoder
    }

    /// The runtime of the store's core, whose clock times its operations.
    pub(crate) fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    /// A batch of writes to the store.
    pub fn write_batch(&self) -> WriteBatch<'_, F> {
        WriteBatch {
            kv: self,
            batch: self.db.indexed_batch(),
            encoder: self.encoder,
            key: Vec::new(),
            end: Vec::new(),
            prefix: Vec::new(),
        }
    }

    /// Reads the key that `comparison` finds from `key` into `buf`, and
    /// returns whether there is one. On `true`, [`GetBuf::key`] and
    /// [`GetBuf::value`] hold the key found and its value.
    ///
    /// `Equal` and the exact match of `Floor` find an internal key too.
    /// Otherwise, the internal keys are left out unless `opts` shows them.
    /// The comparison is roble's: one read, at one point in time, which
    /// allocates nothing once `buf` has grown (D39). A read that lands on an
    /// internal key it leaves out, with regular keys on their other side, is
    /// made again on a snapshot, which jumps over them at one point in time
    /// too: it reads into `buf` as well, and allocates only to make the
    /// snapshot.
    pub async fn get(
        &self,
        key: &[u8],
        comparison: Comparison,
        opts: IteratorOpts,
        buf: &mut GetBuf,
    ) -> Result<bool, DbError> {
        let _timer = self.read_latency.timer();
        self.read_count.inc();
        let found = self.get_into(key, comparison, opts, buf).await;
        match &found {
            Ok(true) => self.read_bytes.add(buf.value().len() as u64),
            Ok(false) => {}
            Err(_) => self.read_errors.inc(),
        }
        found
    }

    async fn get_into(
        &self,
        key: &[u8],
        comparison: Comparison,
        opts: IteratorOpts,
        buf: &mut GetBuf,
    ) -> Result<bool, DbError> {
        let GetBuf {
            read,
            encoded,
            key: found,
        } = buf;
        found.clear();
        let mut k = self.encoder.encode(key, encoded);
        if let (start, None) = self.encoder.internal_key_range()
            && comparison == Comparison::Lower
            && !opts.include_internal_keys
        {
            // They run to the end of the keyspace: below their start
            k = k.min(start);
        }
        if !self.db.get_into(k, comparison, read).await? {
            return Ok(false);
        }
        if comparison == Comparison::Equal {
            found.extend_from_slice(key);
            return Ok(true);
        }
        if !self.leaves_out(read.key(), k, comparison, opts) {
            found.extend_from_slice(self.encoder.decode(read.key(), encoded));
            return Ok(true);
        }
        if !self
            .get_past_internal_keys(k, comparison, opts, read)
            .await?
        {
            return Ok(false);
        }
        found.extend_from_slice(self.encoder.decode(read.key(), encoded));
        Ok(true)
    }

    /// Whether a read with `comparison` from the encoded key `k` leaves out
    /// the key `found`: an internal key, unless `opts` shows them or it is the
    /// exact match of `Floor`.
    fn leaves_out(
        &self,
        found: &[u8],
        k: &[u8],
        comparison: Comparison,
        opts: IteratorOpts,
    ) -> bool {
        !opts.include_internal_keys
            && self.encoder.is_internal_key(found)
            && !(comparison == Comparison::Floor && found == k)
    }

    /// Makes a read with `comparison` from the encoded key `k` again on a
    /// snapshot, into `buf`, once a read of the store landed on an internal
    /// key that it leaves out, and jumps over the internal keys if it lands on
    /// one again. Returns whether it found a key. The jump and the read before
    /// it see the store at one point in time: with a read of the store each, a
    /// batch that commits between the two could move the key that each point
    /// in time has out of their sight.
    async fn get_past_internal_keys(
        &self,
        k: &[u8],
        comparison: Comparison,
        opts: IteratorOpts,
        buf: &mut roble::GetBuf,
    ) -> roble::Result<bool> {
        let (start, end) = self.encoder.internal_key_range();
        let (past, how) = match comparison {
            Comparison::Ceiling | Comparison::Higher => match end {
                Some(end) => (end, Comparison::Ceiling),
                // They run to the end of the keyspace: the read found no key
                // after `k` but them
                None => return Ok(false),
            },
            _ => (start, Comparison::Lower),
        };
        let snapshot = self.db.snapshot()?;
        let found = snapshot.get_into(k, comparison, buf).await?;
        if found && self.leaves_out(buf.key(), k, comparison, opts) {
            return snapshot.get_into(past, how, buf).await;
        }
        Ok(found)
    }

    /// The keys from `lower` up to `upper`, with their values, positioned on
    /// the first. An empty bound is no bound, except for an upper bound that
    /// `opts` includes, which can be the empty key.
    pub async fn range_scan(
        &self,
        lower: &[u8],
        upper: &[u8],
        opts: IteratorOpts,
    ) -> Result<KeyIter<F>, DbError> {
        let mut lower_buf = Vec::new();
        let lower = if lower.is_empty() {
            None
        } else {
            Some(self.encoder.encode(lower, &mut lower_buf))
        };
        let mut upper_buf = Vec::new();
        let successor;
        let upper = if opts.include_upper_bound {
            // The smallest key after the bound's. Appending to the key rather
            // than to its encoding wouldn't do: with the hierarchical encoding,
            // a key ending in "//" would move to the next level
            successor = encoded_successor(self.encoder.encode(upper, &mut upper_buf));
            Some(successor.as_slice())
        } else if upper.is_empty() {
            None
        } else {
            Some(self.encoder.encode(upper, &mut upper_buf))
        };
        let mut it = KeyIter::new(self.bounded_scan(lower, upper, opts)?, self.encoder, opts);
        it.first().await?;
        Ok(it)
    }

    /// The keys from `lower` up to `upper`, with their values, positioned on
    /// the last. An empty bound is no bound.
    pub async fn key_range_scan_reverse(
        &self,
        lower: &[u8],
        upper: &[u8],
        opts: IteratorOpts,
    ) -> Result<KeyIter<F>, DbError> {
        let mut lower_buf = Vec::new();
        let lower = if lower.is_empty() {
            None
        } else {
            Some(self.encoder.encode(lower, &mut lower_buf))
        };
        let mut upper_buf = Vec::new();
        let upper = if upper.is_empty() {
            None
        } else {
            Some(self.encoder.encode(upper, &mut upper_buf))
        };
        let mut it = KeyIter::new(self.bounded_scan(lower, upper, opts)?, self.encoder, opts);
        it.last().await?;
        Ok(it)
    }

    /// The keys that start with `prefix` and sort before `end`, or all of
    /// them if `end` is empty, internal keys included, as the store holds them
    /// now: the iterator is positioned with `seek_ge` or `seek_lt`, and its
    /// lookups read the other keys at the same point in time.
    pub fn key_prefix_iterator(&self, prefix: &[u8], end: &[u8]) -> Result<PrefixIter<F>, DbError> {
        let ranges = self.encoder.prefix_ranges(prefix);
        let mut buf = Vec::new();
        let (lower, mut upper) = ranges.bounds();
        if !end.is_empty() {
            // An end before the keys with the prefix leaves none
            let end = self.encoder.encode(end, &mut buf);
            if end < lower {
                upper = Some(lower);
            } else if upper.is_none_or(|upper| end < upper) {
                upper = Some(end);
            }
        }
        let snapshot = self.db.snapshot()?;
        let scan = snapshot.range((Bound::Included(lower), bound(upper)))?;
        Ok(PrefixIter {
            snapshot,
            scan,
            encoder: self.encoder,
            ranges,
            key: Vec::new(),
            buf,
            found: roble::GetBuf::new(),
        })
    }

    /// The regular keys from the one that [`get`](Self::get) finds with
    /// `comparison`, which can't be `Equal`, moving away from `key`: with
    /// `next` for `Ceiling` and `Higher`, and with `prev` for `Floor` and
    /// `Lower`.
    pub async fn seek(&self, key: &[u8], comparison: Comparison) -> Result<KeyIter<F>, DbError> {
        self.read_count.inc();
        let mut buf = Vec::new();
        let k = self.encoder.encode(key, &mut buf);
        let successor;
        let (lower, upper) = match comparison {
            Comparison::Ceiling | Comparison::Higher => (Some(k), None),
            Comparison::Floor => {
                successor = encoded_successor(k);
                (None, Some(successor.as_slice()))
            }
            // Below the empty key, which leaves no key
            Comparison::Lower => (None, Some(k)),
            Comparison::Equal => return Err(DbError::UnsupportedSeek(comparison)),
        };
        let opts = IteratorOpts::NO_INTERNAL_KEYS;
        let mut it = KeyIter::new(self.bounded_scan(lower, upper, opts)?, self.encoder, opts);
        match comparison {
            Comparison::Ceiling | Comparison::Higher => {
                // The lower bound is the key itself, which Higher steps over
                if it.first().await? && comparison == Comparison::Higher && it.scan.key() == k {
                    it.next().await?;
                }
            }
            _ => {
                it.last().await?;
            }
        }
        Ok(it)
    }

    /// Visits the regular keys, with their values, in order from the stored
    /// key `start` on, until `visit` returns false. It returns the stored key
    /// to start the next scan from, right after the last key visited, or
    /// `None` if that was the last key. A stored key keeps its position, which
    /// the key decoded from it can lose (see [`Encoder::decode`]).
    pub async fn scan<E: From<DbError>>(
        &self,
        start: &[u8],
        mut visit: impl FnMut(&[u8], &[u8]) -> Result<bool, E>,
    ) -> Result<Option<Vec<u8>>, E> {
        let opts = IteratorOpts::NO_INTERNAL_KEYS;
        let scan = self
            .bounded_scan(Some(start), None, opts)
            .map_err(DbError::from)?;
        let mut it = KeyIter::new(scan, self.encoder, opts);
        let mut valid = it.first().await?;
        while valid {
            if !visit(it.key(), it.value())? {
                let next = encoded_successor(it.scan.key());
                return Ok(it.next().await?.then_some(next));
            }
            valid = it.next().await?;
        }
        Ok(None)
    }

    /// Compares two keys in the order of the store, which their encodings
    /// give, encoding them into the two buffers.
    pub fn compare_keys(
        &self,
        a: &[u8],
        b: &[u8],
        a_buf: &mut Vec<u8>,
        b_buf: &mut Vec<u8>,
    ) -> Ordering {
        self.encoder
            .encode(a, a_buf)
            .cmp(self.encoder.encode(b, b_buf))
    }

    /// Writes what the memtable holds to a table.
    pub async fn flush(&self) -> Result<(), DbError> {
        self.db.flush().await?;
        Ok(())
    }

    /// Flushes the store, then closes it, even when the flush fails.
    pub async fn close(self) -> Result<(), DbError> {
        let flushed = self.db.flush().await;
        self.db.close().await?;
        flushed?;
        Ok(())
    }

    /// Closes the store and removes its files. Its directory is left behind,
    /// empty: roble's filesystem doesn't remove one.
    pub async fn delete(self) -> Result<(), DbError> {
        database_replaced(&self.generations, &self.generation_key);
        self.db.destroy().await?;
        Ok(())
    }

    /// The bytes that the files of the store take.
    pub async fn disk_usage(&self) -> Result<u64, DbError> {
        Ok(self.db.disk_usage().await?)
    }

    /// Takes a snapshot of the store, as Go's `Snapshot`: a checkpoint of its
    /// files, with the marker of its key encoding, in a directory of its own
    /// under the snapshots of the data directory, while the store takes writes
    /// meanwhile. It flushes the store first, so that the snapshot holds every
    /// write committed before it. [`Snapshot::close`] removes its files.
    ///
    /// # Errors
    ///
    /// - [`DbError::SnapshotExists`]: the directory of the snapshot holds
    ///   files already.
    /// - [`DbError::Store`]: the flush, the checkpoint or the filesystem
    ///   failed, which can leave a part of the snapshot behind, as Go does,
    ///   until the server starts again.
    pub async fn snapshot(&self) -> Result<Snapshot<F>, DbError> {
        snapshot::new_snapshot(self).await
    }

    /// A scan of the encoded keys from `lower` up to `upper`. Unless `opts`
    /// shows them, it leaves out the internal keys with the hierarchical
    /// encoding, where they run to the end of the keyspace: the regular keys
    /// all sort before them.
    fn bounded_scan(
        &self,
        lower: Option<&[u8]>,
        mut upper: Option<&[u8]>,
        opts: IteratorOpts,
    ) -> roble::Result<Scan<F>> {
        if let (start, None) = self.encoder.internal_key_range()
            && !opts.include_internal_keys
            && upper.is_none_or(|upper| start < upper)
        {
            upper = Some(start);
        }
        let lower = lower.map_or(Bound::Unbounded, Bound::Included);
        self.db.range((lower, bound(upper)))
    }
}

/// The smallest encoded key after `encoded`.
fn encoded_successor(encoded: &[u8]) -> Vec<u8> {
    let mut successor = Vec::with_capacity(encoded.len() + 1);
    successor.extend_from_slice(encoded);
    successor.push(0);
    successor
}

/// An upper bound, which `None` leaves open.
fn bound(upper: Option<&[u8]>) -> Bound<&[u8]> {
    upper.map_or(Bound::Unbounded, Bound::Excluded)
}

/// The working space of [`Kv::get`], which the caller keeps from one read to
/// the next: once its buffers have grown to the size of the keys and values, a
/// read allocates nothing (D39), unless it reads past the internal keys on a
/// snapshot, which allocates to make the snapshot.
#[derive(Debug, Default)]
pub struct GetBuf {
    /// The read of the store, or of the snapshot that reads past the internal
    /// keys.
    pub(crate) read: roble::GetBuf,
    /// The key read, encoded, then the key found, decoded, when the decoding
    /// is not the key itself.
    pub(crate) encoded: Vec<u8>,
    pub(crate) key: Vec<u8>,
}

impl GetBuf {
    /// Working space that hasn't been used yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The key that the last read found.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// Its value.
    #[must_use]
    pub fn value(&self) -> &[u8] {
        self.read.value()
    }
}

/// Jumps over the internal keys when a scan that leaves them out lands on
/// one: one seek, rather than a step through every one of them. Only with the
/// natural encoding, where a regular key can sort after them: with the
/// hierarchical one, the scan's upper bound leaves them out.
#[derive(Clone, Copy, Debug)]
struct InternalKeySkipper(Option<(&'static [u8], &'static [u8])>);

impl InternalKeySkipper {
    fn new(encoder: Encoder, opts: IteratorOpts) -> Self {
        match encoder.internal_key_range() {
            (start, Some(end)) if !opts.include_internal_keys => Self(Some((start, end))),
            _ => Self(None),
        }
    }

    /// Moves the scan forward past the internal keys, if it is on one.
    async fn forward<F: Fs>(self, scan: &mut Scan<F>) -> roble::Result<()> {
        if let Some((start, end)) = self.0
            && scan.is_valid()
            && start <= scan.key()
            && scan.key() < end
        {
            scan.seek_ge(end).await?;
        }
        Ok(())
    }

    /// Moves the scan back before the internal keys, if it is on one.
    async fn backward<F: Fs>(self, scan: &mut Scan<F>) -> roble::Result<()> {
        if let Some((start, end)) = self.0
            && scan.is_valid()
            && start <= scan.key()
            && scan.key() < end
        {
            scan.seek_lt(start).await?;
        }
        Ok(())
    }
}

/// The keys of a range of a store or of a batch, with their values. A method
/// that moves it returns whether it is on a key: it is on none past either end
/// of the range, and after an error.
#[derive(Debug)]
pub struct KeyIter<F: Fs = FileFs> {
    scan: Scan<F>,
    encoder: Encoder,
    skipper: InternalKeySkipper,
    /// The key it is on, decoded.
    key: Vec<u8>,
    /// The key of a seek, encoded, or else the key it is on, decoded.
    buf: Vec<u8>,
}

impl<F: Fs> KeyIter<F> {
    fn new(scan: Scan<F>, encoder: Encoder, opts: IteratorOpts) -> Self {
        KeyIter {
            scan,
            encoder,
            skipper: InternalKeySkipper::new(encoder, opts),
            key: Vec::new(),
            buf: Vec::new(),
        }
    }

    /// Whether it is on a key.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.scan.is_valid()
    }

    /// The key it is on.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// Its value.
    ///
    /// # Panics
    ///
    /// If the iterator is on no key.
    #[must_use]
    pub fn value(&self) -> &[u8] {
        self.scan.value()
    }

    /// Moves to the next key.
    pub async fn next(&mut self) -> Result<bool, DbError> {
        self.scan.next().await?;
        self.skipper.forward(&mut self.scan).await?;
        Ok(self.settle())
    }

    /// Moves to the previous key.
    pub async fn prev(&mut self) -> Result<bool, DbError> {
        self.scan.prev().await?;
        self.skipper.backward(&mut self.scan).await?;
        Ok(self.settle())
    }

    /// Moves to the first key at or after `key`.
    pub async fn seek_ge(&mut self, key: &[u8]) -> Result<bool, DbError> {
        let encoded = self.encoder.encode(key, &mut self.buf);
        self.scan.seek_ge(encoded).await?;
        self.skipper.forward(&mut self.scan).await?;
        Ok(self.settle())
    }

    /// Moves to the last key before `key`.
    pub async fn seek_lt(&mut self, key: &[u8]) -> Result<bool, DbError> {
        let encoded = self.encoder.encode(key, &mut self.buf);
        self.scan.seek_lt(encoded).await?;
        self.skipper.backward(&mut self.scan).await?;
        Ok(self.settle())
    }

    async fn first(&mut self) -> Result<bool, DbError> {
        self.scan.first().await?;
        self.skipper.forward(&mut self.scan).await?;
        Ok(self.settle())
    }

    async fn last(&mut self) -> Result<bool, DbError> {
        self.scan.last().await?;
        self.skipper.backward(&mut self.scan).await?;
        Ok(self.settle())
    }

    /// Decodes the key it landed on, and returns whether there is one.
    fn settle(&mut self) -> bool {
        self.key.clear();
        if !self.scan.is_valid() {
            return false;
        }
        let key = self.encoder.decode(self.scan.key(), &mut self.buf);
        self.key.extend_from_slice(key);
        true
    }
}

/// The keys of a store that start with a prefix, from [`Kv::key_prefix_iterator`].
/// The hierarchical encoding sorts them in one range for each level, with
/// other keys in between: the iterator seeks from one range to the next.
#[derive(Debug)]
pub struct PrefixIter<F: Fs = FileFs> {
    /// The store as it was when the iterator was made, which the scan and the
    /// lookups read.
    snapshot: roble::Snapshot<F>,
    scan: Scan<F>,
    encoder: Encoder,
    ranges: PrefixRanges,
    /// The key it is on, decoded.
    key: Vec<u8>,
    /// The key of a seek or of a lookup, encoded, or the start of a range, or
    /// else the key it is on, decoded.
    buf: Vec<u8>,
    /// What the last lookup found, in buffers that it keeps from one lookup to
    /// the next.
    found: roble::GetBuf,
}

impl<F: Fs> PrefixIter<F> {
    /// Whether it is on a key.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.scan.is_valid()
    }

    /// The key it is on.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// Moves to the next key with the prefix.
    pub async fn next(&mut self) -> Result<bool, DbError> {
        self.scan.next().await?;
        self.forward().await
    }

    /// Moves to the previous key with the prefix.
    pub async fn prev(&mut self) -> Result<bool, DbError> {
        self.scan.prev().await?;
        self.backward().await
    }

    /// Moves to the first key with the prefix at or after `key`.
    pub async fn seek_ge(&mut self, key: &[u8]) -> Result<bool, DbError> {
        let encoded = self.encoder.encode(key, &mut self.buf);
        self.scan.seek_ge(encoded).await?;
        self.forward().await
    }

    /// Moves to the last key with the prefix before `key`.
    pub async fn seek_lt(&mut self, key: &[u8]) -> Result<bool, DbError> {
        let encoded = self.encoder.encode(key, &mut self.buf);
        self.scan.seek_lt(encoded).await?;
        self.backward().await
    }

    /// The value of `key`, wherever it sorts, as the store held it when the
    /// iterator was made, or `None` if it held none. The iterator stays where
    /// it is. Once the buffers of the lookups have grown and the blocks they
    /// read are in the cache, a lookup allocates nothing (D39).
    pub async fn lookup(&mut self, key: &[u8]) -> Result<Option<&[u8]>, DbError> {
        let encoded = self.encoder.encode(key, &mut self.buf);
        let found = self
            .snapshot
            .get_into(encoded, Comparison::Equal, &mut self.found)
            .await?;
        Ok(found.then(|| self.found.value()))
    }

    /// Moves the scan from a key between two ranges to the start of the next
    /// one, which there is: the scan ends where the last range does.
    async fn forward(&mut self) -> Result<bool, DbError> {
        while self.scan.is_valid() && !self.ranges.contains(self.scan.key()) {
            let start = self
                .ranges
                .next_start(self.scan.key(), &mut self.buf)
                .expect("a key of the scan in no range has one after it");
            self.scan.seek_ge(start).await?;
        }
        Ok(self.settle())
    }

    /// Moves the scan from a key between two ranges to the end of the
    /// previous one, which there is: the scan starts where the first range
    /// does.
    async fn backward(&mut self) -> Result<bool, DbError> {
        while self.scan.is_valid() && !self.ranges.contains(self.scan.key()) {
            let end = self
                .ranges
                .prev_end(self.scan.key(), &mut self.buf)
                .expect("a key of the scan in no range has one before it");
            self.scan.seek_lt(end).await?;
        }
        Ok(self.settle())
    }

    /// Decodes the key it landed on, and returns whether there is one.
    fn settle(&mut self) -> bool {
        self.key.clear();
        if !self.scan.is_valid() {
            return false;
        }
        let key = self.encoder.decode(self.scan.key(), &mut self.buf);
        self.key.extend_from_slice(key);
        true
    }
}

/// A batch of writes to a store, which reads the store through them, and
/// applies them all at once when it commits. Dropping it discards it.
#[derive(Debug)]
pub struct WriteBatch<'a, F: Fs = FileFs> {
    /// The store, whose metrics it records.
    kv: &'a Kv<F>,
    batch: IndexedBatch<'a, F>,
    encoder: Encoder,
    /// The key of a write or of a read, or the lower bound of a range, encoded.
    key: Vec<u8>,
    /// The upper bound of a range, encoded, or a key found, decoded.
    end: Vec<u8>,
    /// The internal key prefix, encoded.
    prefix: Vec<u8>,
}

impl<F: Fs> WriteBatch<'_, F> {
    /// Puts `value` in `key`.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<(), DbError> {
        let key = self.encoder.encode(key, &mut self.key);
        let put = self.batch.put(key, value);
        self.written(put)
    }

    /// Puts in `key` a value of `len` bytes, which `fill` writes into the
    /// batch: a message is encoded once, into the batch, rather than into a
    /// buffer that is then copied.
    pub fn put_with(
        &mut self,
        key: &[u8],
        len: usize,
        fill: impl FnOnce(&mut [u8]),
    ) -> Result<(), DbError> {
        let key = self.encoder.encode(key, &mut self.key);
        let put = self.batch.put_with(key, len, fill);
        self.written(put)
    }

    /// Deletes `key`.
    pub fn delete(&mut self, key: &[u8]) -> Result<(), DbError> {
        let key = self.encoder.encode(key, &mut self.key);
        let deleted = self.batch.delete(key);
        self.written(deleted)
    }

    /// Deletes the keys from `lower` up to `upper`. Fails unless `lower`
    /// encodes below `upper`: roble refuses the other ranges, which Pebble
    /// takes as nothing to delete (`docs/rust/2-architecture.md` §5).
    pub fn delete_range(&mut self, lower: &[u8], upper: &[u8]) -> Result<(), DbError> {
        let lower = self.encoder.encode(lower, &mut self.key);
        let upper = self.encoder.encode(upper, &mut self.end);
        let deleted = self.batch.delete_range(lower, upper);
        self.written(deleted)
    }

    /// The value of `key`, with the writes of the batch applied, or `None` if
    /// it has none.
    pub async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, DbError> {
        let key = self.encoder.encode(key, &mut self.key);
        let found = match failpoint::eval::<io::ErrorKind>(BATCH_GET_NEW_ITER) {
            Some(kind) => Err(io::Error::from(kind).into()),
            None => self.batch.get(key, Comparison::Equal).await,
        };
        match found {
            Ok(found) => Ok(found.map(|found| found.value)),
            Err(error) => {
                self.kv.read_errors.inc();
                Err(error.into())
            }
        }
    }

    /// The greatest key below `key`, internal keys included, with the writes
    /// of the batch applied, or `None` if there is none.
    pub async fn find_lower(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, DbError> {
        let key = self.encoder.encode(key, &mut self.key);
        let Some(found) = self.batch.get(key, Comparison::Lower).await? else {
            return Ok(None);
        };
        Ok(Some(
            self.encoder.decode(&found.key, &mut self.end).to_vec(),
        ))
    }

    /// The keys from `lower` up to `upper`, internal keys included, with their
    /// values, and with the writes of the batch as they are now, positioned on
    /// the first. An upper bound that encodes to the empty key is no bound.
    pub async fn range_scan(&mut self, lower: &[u8], upper: &[u8]) -> Result<KeyIter<F>, DbError> {
        let (lower, upper) = scan_bounds(self.encoder, lower, upper, &mut self.key, &mut self.end);
        let scan = self.batch.range((Bound::Included(lower), bound(upper)))?;
        let mut it = KeyIter::new(scan, self.encoder, IteratorOpts::SHOW_INTERNAL_KEYS);
        it.first().await?;
        Ok(it)
    }

    /// Whether the range from `lower` up to `upper`, with the bounds read as
    /// [`range_scan`](Self::range_scan) reads them, can hold internal keys,
    /// and regular keys. It answers from the bounds alone, not from the keys
    /// stored.
    pub fn range_overlaps(&mut self, lower: &[u8], upper: &[u8]) -> (bool, bool) {
        let (lower, upper) = scan_bounds(self.encoder, lower, upper, &mut self.key, &mut self.end);
        if upper.is_some_and(|upper| lower >= upper) {
            return (false, false);
        }
        // Every internal key sorts at or after their prefix, with either
        // encoding, while the region of the hierarchical one starts lower: a
        // range that ends at the prefix holds no internal key. The regular
        // keys sort before the internal ones and, with the natural encoding,
        // after them too.
        let start = self.encoder.encode(INTERNAL_KEY_PREFIX, &mut self.prefix);
        let (_, end) = self.encoder.internal_key_range();
        let internal_keys =
            upper.is_none_or(|upper| start < upper) && end.is_none_or(|end| lower < end);
        let regular_keys =
            lower < start || end.is_some_and(|end| upper.is_none_or(|upper| end < upper));
        (internal_keys, regular_keys)
    }

    /// How many writes it holds.
    #[must_use]
    pub fn count(&self) -> u32 {
        self.batch.count()
    }

    /// The size of the writes it holds, in bytes.
    #[must_use]
    pub fn size(&self) -> usize {
        self.batch.len()
    }

    /// `init` updated with the bytes of the batch, which are the ones that Go
    /// builds for the same writes.
    #[must_use]
    pub fn checksum(&self, init: Checksum) -> Checksum {
        init.update(self.batch.as_bytes())
    }

    /// Applies the writes to the store.
    pub async fn commit(self) -> Result<(), DbError> {
        let kv = self.kv;
        let (count, size) = (u64::from(self.count()), self.size() as u64);
        kv.write_count.add(count);
        kv.write_bytes.add(size);
        kv.batch_count_histo.record(count);
        kv.batch_size_histo.record(size);
        let _timer = kv.batch_commit_latency.timer();
        let committed = self.batch.commit().await;
        if committed.is_err() {
            kv.write_errors.inc();
        }
        Ok(committed?)
    }

    fn written(&self, written: roble::Result<()>) -> Result<(), DbError> {
        if written.is_err() {
            self.kv.write_errors.inc();
        }
        Ok(written?)
    }
}

/// The bounds of a batch's range scan, encoded into the buffers. An upper
/// bound that encodes to the empty key is no bound: only the natural encoding
/// encodes a key to it, the empty key.
fn scan_bounds<'a>(
    encoder: Encoder,
    lower: &'a [u8],
    upper: &'a [u8],
    lower_buf: &'a mut Vec<u8>,
    upper_buf: &'a mut Vec<u8>,
) -> (&'a [u8], Option<&'a [u8]>) {
    let lower = encoder.encode(lower, lower_buf);
    let upper = encoder.encode(upper, upper_buf);
    (lower, (!upper.is_empty()).then_some(upper))
}

/// Writes the files of a snapshot that a leader sends, chunk by chunk, in place
/// of the store of a shard, as Go's `pebbleSnapshotLoader`: the files of a
/// checkpoint of the leader's store, which roble and Pebble both open.
///
/// The store is removed when the loader is created. Once
/// [`complete`](Self::complete), its files and the directory are durable: the
/// leader doesn't send the snapshot again once the follower acknowledged it.
/// [`close`](Self::close) removes what a loader that didn't complete wrote.
pub struct SnapshotLoader<F: Fs> {
    fs: F,
    dir: PathBuf,
    /// The file being written, and the offset of its next chunk.
    file: Option<(F::Disk, u64)>,
    complete: bool,
}

impl<F: Fs> fmt::Debug for SnapshotLoader<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnapshotLoader")
            .field("dir", &self.dir)
            .field("writing", &self.file.is_some())
            .field("complete", &self.complete)
            .finish()
    }
}

impl<F: Fs> Factory<F> {
    /// A loader of a snapshot in place of the store of `shard` of
    /// `namespace`, as Go's `NewSnapshotLoader`. It removes the files of the
    /// store, which must be closed: the store is replaced from here on,
    /// whether or not the snapshot completes. roble's filesystem removes no
    /// directory: the empty ones stay.
    ///
    /// # Errors
    ///
    /// - [`DbError::InvalidNamespace`]: `namespace` can't name a directory.
    /// - [`DbError::Store`]: the filesystem failed.
    pub async fn new_snapshot_loader(
        &self,
        namespace: &str,
        shard: i64,
    ) -> Result<SnapshotLoader<F>, DbError> {
        validate_namespace(namespace)?;
        let fs = self.env.fs.clone();
        let dir = self.database_dir(namespace, shard);
        // The store is replaced from here on, whether or not the install
        // completes
        database_replaced(&self.generations, &generation_key(namespace, shard));
        remove_all(&fs, &dir).await?;
        fs.mkdir_all(&dir).await?;
        Ok(SnapshotLoader {
            fs,
            dir,
            file: None,
            complete: false,
        })
    }
}

impl<F: Fs> SnapshotLoader<F> {
    /// Writes `content`, the chunk `index` of `count` of the file `name`, as
    /// Go's `AddChunk`: the first chunk creates the file, and the last syncs
    /// and closes it.
    ///
    /// # Errors
    ///
    /// - [`DbError::InvalidSnapshotFile`]: `name` isn't the name of a file in
    ///   the directory of the store.
    /// - [`DbError::InconsistentSnapshot`]: a file starts before the last one
    ///   ended, or a chunk comes for no file.
    /// - [`DbError::Store`]: the filesystem failed.
    pub async fn add_chunk(
        &mut self,
        name: &str,
        index: i32,
        count: i32,
        content: &[u8],
    ) -> Result<(), DbError> {
        if index == 0 {
            if self.file.is_some() {
                return Err(DbError::InconsistentSnapshot {
                    reason: "previous file not finished",
                });
            }
            if !is_file_name(name) {
                return Err(DbError::InvalidSnapshotFile {
                    name: name.to_owned(),
                });
            }
            let disk = self.fs.create(&self.dir.join(name)).await?;
            self.file = Some((disk, 0));
        }
        let Some((disk, offset)) = &mut self.file else {
            return Err(DbError::InconsistentSnapshot {
                reason: "chunk of no file",
            });
        };
        let (written, _) = disk
            .write(WriteBuf::new(content.to_vec()), *offset, Default::default())
            .await;
        written?;
        *offset += content.len() as u64;
        if index == count - 1 {
            let (disk, _) = self.file.take().expect("a file is being written");
            let synced = disk.sync(Default::default()).await;
            let closed = disk.close().await;
            synced?;
            closed?;
        }
        Ok(())
    }

    /// Makes the names of the files durable, and that of the directory of the
    /// store, which was created again, as Go's `Complete`.
    ///
    /// # Errors
    ///
    /// [`DbError::Store`]: the filesystem failed.
    pub async fn complete(&mut self) -> Result<(), DbError> {
        self.fs.sync_dir(&self.dir).await?;
        let parent = self.dir.parent().unwrap_or(Path::new(""));
        self.fs.sync_dir(parent).await?;
        self.complete = true;
        Ok(())
    }

    /// Ends the loader, as Go's `Close`: unless it completed, it removes the
    /// files it wrote.
    ///
    /// # Errors
    ///
    /// [`DbError::Store`]: the filesystem failed.
    pub async fn close(mut self) -> Result<(), DbError> {
        let file = self.file.take();
        if let Some((disk, _)) = file {
            disk.close().await?;
        }
        if self.complete {
            return Ok(());
        }
        Ok(remove_all(&self.fs, &self.dir).await?)
    }
}

/// Records that the store of the shard of `key` is being replaced or deleted.
fn database_replaced(generations: &RefCell<HashMap<String, u64>>, key: &str) {
    *generations.borrow_mut().entry(key.to_owned()).or_default() += 1;
}

/// The key of the generations of the store of `shard` of `namespace`.
fn generation_key(namespace: &str, shard: i64) -> String {
    format!("{namespace}/{shard}")
}

/// Whether `name` is the name of a file in a directory, as the sender of a
/// snapshot names them, as Go checks it: no path, no traversal.
fn is_file_name(name: &str) -> bool {
    let mut components = Path::new(name).components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(file)), None) => file == name,
        _ => false,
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

#[cfg(any(test, feature = "test-util"))]
pub mod tests;
