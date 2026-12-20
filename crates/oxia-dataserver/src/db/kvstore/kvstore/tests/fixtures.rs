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

use std::cell::RefCell;
use std::cmp::Ordering;
use std::fmt::Debug;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::Weak;
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use std::{fmt, io};

use buffa::Message;
use opentelemetry::KeyValue;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::reader::MetricReader;
use opentelemetry_sdk::metrics::{InstrumentKind, ManualReader, Pipeline, Temporality};
use oxia_common::compare::Encoder;
use oxia_proto::proto::StorageEntry;
use oxia_runtime::Runtime;
use oxia_runtime::dst;
use roble::sim::SimFs;
use roble::{Disk, FileFs, Fs, WriteBuf};

use super::super::*;
use crate::db::DbError;
use crate::db::kvstore::Comparison::Equal;
use crate::db::kvstore::SnapshotChunk;
use crate::db::kvstore::{Comparison, Snapshot};
use crate::tests::OnDisk;

/// The namespace of the stores of the tests.
pub(in crate::db::kvstore) const NAMESPACE: &str = "default";

pub(super) const NO_INTERNAL_KEYS: IteratorOpts = IteratorOpts::NO_INTERNAL_KEYS;
pub(super) const SHOW_INTERNAL_KEYS: IteratorOpts = IteratorOpts::SHOW_INTERNAL_KEYS;

pub(super) const ENCODERS: [Encoder; 2] = [Encoder::Natural, Encoder::Hierarchical];

/// With the natural encoding, a regular key is stored as it is: a key whose
/// bytes sort after the encoded internal prefix, `ff ff "oxia/"`, is stored
/// after the internal keys, which a scan has to seek over rather than leave
/// out with its upper bound.
pub(super) const KEY_BEFORE_INTERNAL_REGION: &[u8] = b"\xff\xffa";
pub(super) const KEY_AFTER_INTERNAL_REGION: &[u8] = b"\xff\xffz";

/// Runs `test` in a simulation, with a factory of stores on a simulated
/// filesystem, with the options of Go's `NewFactoryOptionsForTest`.
pub(in crate::db::kvstore) fn simulate<T>(test: impl AsyncFnOnce(Factory<SimFs>, SimFs) -> T) -> T {
    crate::tests::logged(|| {
        dst::run(async move |runtime| {
            let fs = SimFs::new();
            let options = FactoryOptions {
                data_dir: PathBuf::from("data"),
                cache_size_mb: 1,
                use_wal: false,
                sync_data: false,
            };
            let factory = Factory::new(StoreEnv::new(fs.clone(), runtime), options);
            test(factory, fs).await
        })
    })
}

/// The store of shard 1, with `encoder`.
pub(in crate::db::kvstore) async fn new_kv(
    factory: &Factory<SimFs>,
    encoder: Encoder,
) -> Kv<SimFs> {
    factory.new_kv(NAMESPACE, 1, Some(encoder)).await.unwrap()
}

/// Puts each key with the value "v-" followed by the key, in one batch.
pub(in crate::db::kvstore) async fn put_all(kv: &Kv<SimFs>, keys: &[&[u8]]) {
    let mut batch = kv.write_batch();
    for key in keys {
        batch.put(key, &[b"v-", *key].concat()).unwrap();
    }
    batch.commit().await.unwrap();
}

/// The files of a closed store of `count` keys, with the natural encoding, as
/// the chunks of a snapshot name them.
pub(super) async fn snapshot_files(
    factory: &Factory<SimFs>,
    fs: &SimFs,
    count: usize,
) -> Vec<(String, Vec<u8>)> {
    let kv = factory
        .new_kv(NAMESPACE, 99, Some(Encoder::Natural))
        .await
        .unwrap();
    let keys: Vec<_> = (0..count).map(|i| format!("key-{i}")).collect();
    let keys: Vec<_> = keys.iter().map(String::as_bytes).collect();
    put_all(&kv, &keys).await;
    kv.close().await.unwrap();
    let dir = factory.database_dir(NAMESPACE, 99);
    let mut files = Vec::new();
    for entry in fs.list(&dir).await.unwrap() {
        if entry.name == Path::new("LOCK") {
            continue;
        }
        let disk = fs
            .open(&dir.join(&entry.name), roble::Access::ReadOnly)
            .await
            .unwrap();
        let len = disk.len().await.unwrap();
        let (read, buf) = disk
            .read(roble::ReadBuf::with_len(len as usize), 0, ())
            .await;
        read.unwrap();
        disk.close().await.unwrap();
        files.push((entry.name.to_string_lossy().into_owned(), buf.into_vec()));
    }
    files
}

/// Checks that the store holds the `count` keys of [`put_keys`].
pub(super) async fn assert_keys(kv: &Kv<SimFs>, count: usize) {
    let mut buf = GetBuf::new();
    for i in 0..count {
        let key = format!("key-{i}");
        let found = kv
            .get(
                key.as_bytes(),
                Equal,
                IteratorOpts::NO_INTERNAL_KEYS,
                &mut buf,
            )
            .await
            .unwrap();
        assert!(found, "{key}");
        assert_eq!(buf.value(), format!("v-{key}").as_bytes());
    }
}

/// Puts the keys `key-0` to `key-<count - 1>`, which [`assert_keys`] checks.
pub(in crate::db::kvstore) async fn put_keys(kv: &Kv<SimFs>, count: usize) {
    let keys: Vec<_> = (0..count).map(|i| format!("key-{i}")).collect();
    let keys: Vec<_> = keys.iter().map(String::as_bytes).collect();
    put_all(kv, &keys).await;
}

/// Reads every chunk of `snapshot`, in order.
pub(in crate::db::kvstore) async fn read_snapshot(
    snapshot: &mut Snapshot<SimFs>,
) -> Vec<SnapshotChunk> {
    let mut chunks = Vec::new();
    while snapshot.valid() {
        chunks.push(snapshot.chunk().await.unwrap());
        snapshot.next();
    }
    chunks
}

/// Puts `entry`, encoded into the batch.
pub(super) fn put_message(batch: &mut WriteBatch<'_, SimFs>, key: &[u8], entry: &StorageEntry) {
    batch
        .put_with(key, entry.encoded_len() as usize, |mut buf| {
            entry.encode(&mut buf)
        })
        .unwrap();
}

/// The key and the value that `comparison` finds from `key`, as text.
pub(super) async fn get(
    kv: &Kv<SimFs>,
    key: &[u8],
    comparison: Comparison,
) -> Option<(String, String)> {
    let mut buf = GetBuf::new();
    let found = kv
        .get(key, comparison, NO_INTERNAL_KEYS, &mut buf)
        .await
        .unwrap();
    found.then(|| (text(buf.key()), text(buf.value())))
}

/// The key that `comparison` finds from `key`, as text.
pub(super) async fn get_key(
    kv: &Kv<SimFs>,
    key: &[u8],
    comparison: Comparison,
    opts: IteratorOpts,
) -> Option<String> {
    let mut buf = GetBuf::new();
    let found = kv.get(key, comparison, opts, &mut buf).await.unwrap();
    found.then(|| text(buf.key()))
}

pub(super) fn found(key: &str, value: &str) -> Option<(String, String)> {
    Some((key.to_owned(), value.to_owned()))
}

/// The store of `shard`, with the natural encoding and `keys`, closed and
/// opened again by a factory whose caches are empty: its reads wait on the
/// disk.
pub(super) async fn new_cold_kv(factory: &Factory<SimFs>, shard: i64, keys: &[&[u8]]) -> Kv<SimFs> {
    let kv = factory
        .new_kv(NAMESPACE, shard, Some(Encoder::Natural))
        .await
        .unwrap();
    put_all(&kv, keys).await;
    kv.close().await.unwrap();
    let cold = Factory::new(factory.env.clone(), factory.options.clone());
    cold.new_kv(NAMESPACE, shard, None).await.unwrap()
}

/// Puts `put`, with the value "v-" followed by the key, and deletes `delete`,
/// in one batch.
pub(super) async fn put_and_delete(kv: &Kv<SimFs>, put: &[u8], delete: &[u8]) {
    let mut batch = kv.write_batch();
    batch.put(put, &[b"v-", put].concat()).unwrap();
    batch.delete(delete).unwrap();
    batch.commit().await.unwrap();
}

/// Runs `future` to its end, with each of its operations of the filesystem
/// waiting once on the disk, and runs `wait` while it waits, with the number of
/// the wait, from 1. Returns its output, and how many times it waited.
pub(super) async fn run_with_disk_waits<T>(
    fs: &SimFs,
    future: impl Future<Output = T>,
    mut wait: impl AsyncFnMut(usize),
) -> (T, usize) {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    let mut waits = 0;
    fs.pause_at(1);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return (output, waits);
        }
        waits += 1;
        wait(waits).await;
        // The operation that it waits on runs when it is polled again: the
        // next one waits
        fs.pause_at(2);
    }
}

/// The keys from the iterator's key on.
pub(super) async fn keys_of(it: &mut KeyIter<SimFs>) -> Vec<Vec<u8>> {
    let mut keys = Vec::new();
    while it.is_valid() {
        keys.push(it.key().to_vec());
        it.next().await.unwrap();
    }
    keys
}

/// The keys from the iterator's key back.
pub(super) async fn keys_back(it: &mut KeyIter<SimFs>) -> Vec<Vec<u8>> {
    let mut keys = Vec::new();
    while it.is_valid() {
        keys.push(it.key().to_vec());
        it.prev().await.unwrap();
    }
    keys
}

/// The keys and the values from the iterator's key on, as "key=value".
pub(super) async fn entries_of(it: &mut KeyIter<SimFs>) -> Vec<String> {
    let mut entries = Vec::new();
    while it.is_valid() {
        entries.push(format!("{}={}", text(it.key()), text(it.value())));
        it.next().await.unwrap();
    }
    entries
}

pub(super) async fn scan_all_keys(kv: &Kv<SimFs>, opts: IteratorOpts) -> Vec<Vec<u8>> {
    keys_of(&mut kv.range_scan(b"", b"", opts).await.unwrap()).await
}

/// The keys of Go's seek and scan tests. With the hierarchical encoding, a key
/// with a 0xff byte decodes to a key with a separator instead, which encodes
/// to another level: only its stored key keeps its position.
pub(super) fn seek_scan_keys(encoder: Encoder) -> Vec<Vec<u8>> {
    let keys: &[&[u8]] = match encoder {
        Encoder::Natural => &[
            b"",
            b"a",
            b"c",
            b"e",
            KEY_BEFORE_INTERNAL_REGION,
            KEY_AFTER_INTERNAL_REGION,
        ],
        Encoder::Hierarchical => &[
            b"", b"/a", b"/a/b", b"/c", b"a\xff/", b"a\xff/b", b"b/x", b"c/y",
        ],
    };
    keys.iter().map(|key| key.to_vec()).collect()
}

/// The store of `shard` with the keys of Go's seek and scan tests, and two
/// internal keys.
pub(super) async fn new_seek_scan_kv(
    factory: &Factory<SimFs>,
    shard: usize,
    encoder: Encoder,
) -> Kv<SimFs> {
    let kv = factory
        .new_kv(NAMESPACE, shard as i64, Some(encoder))
        .await
        .unwrap();
    put_all(&kv, &slices(&seek_scan_keys(encoder))).await;
    put_all(&kv, &[b"__oxia/a", b"__oxia/z"]).await;
    kv
}

/// The keys in the order of the store, as the store returns them: decoded from
/// their stored keys.
pub(super) fn stored_order<K: AsRef<[u8]>>(encoder: Encoder, keys: &[K]) -> Vec<Vec<u8>> {
    let mut stored: Vec<Vec<u8>> = keys
        .iter()
        .map(|key| encoded(encoder, key.as_ref()))
        .collect();
    stored.sort();
    stored
        .iter()
        .map(|key| encoder.decode(key, &mut Vec::new()).to_vec())
        .collect()
}

/// The keys as the store returns them, as text, in their order.
pub(super) fn stored_texts<K: AsRef<[u8]>>(encoder: Encoder, keys: &[K]) -> Vec<String> {
    let decoded: Vec<Vec<u8>> = keys
        .iter()
        .map(|key| {
            encoder
                .decode(&encoded(encoder, key.as_ref()), &mut Vec::new())
                .to_vec()
        })
        .collect();
    texts(&decoded)
}

/// A store whose key "b" is in a table, and "c" and "d" in another, as Go's
/// `newKVWithUnreadableSST`, closed.
pub(super) async fn new_kv_with_two_tables(factory: &Factory<SimFs>) {
    let kv = new_kv(factory, Encoder::Natural).await;
    let tables: [&[&[u8]]; 2] = [&[b"b"], &[b"c", b"d"]];
    for keys in tables {
        put_all(&kv, keys).await;
        kv.flush().await.unwrap();
    }
    kv.close().await.unwrap();
}

/// Runs `read` on the store of shard 1, opened by a factory of its own, whose
/// caches are empty, once with each operation of the filesystem that the read
/// does failing in turn. The read fails, or returns what it returns when
/// nothing fails.
pub(super) async fn assert_read_failures<T: PartialEq + Debug>(
    factory: &Factory<SimFs>,
    fs: &SimFs,
    read: impl AsyncFn(&Kv<SimFs>) -> Result<T, DbError>,
) {
    let open = async || {
        let cold = Factory::new(factory.env.clone(), factory.options.clone());
        cold.new_kv(NAMESPACE, 1, None).await.unwrap()
    };
    let kv = open().await;
    let expected = read(&kv).await.unwrap();
    kv.close().await.unwrap();

    let mut failures = 0;
    for n in 1.. {
        let kv = open().await;
        let ops = fs.ops();
        fs.fail_at(n);
        let result = read(&kv).await;
        fs.stop_failing();
        let failed = fs.ops() - ops >= n;
        match result {
            Ok(found) => assert_eq!(found, expected, "operation {n}"),
            Err(err) => {
                assert!(
                    err.to_string().contains("simulated failure"),
                    "operation {n}: {err}"
                );
                failures += 1;
            }
        }
        kv.close().await.unwrap();
        if !failed {
            break;
        }
    }
    assert!(failures > 0);
}

/// Asserts that the iterator is on the key `i` of `keys`, or on none if there
/// is no such key.
pub(super) fn assert_iterator_at(
    it: &PrefixIter<SimFs>,
    keys: &[&Vec<u8>],
    i: Option<usize>,
    context: &str,
) {
    match i.and_then(|i| keys.get(i)) {
        Some(key) => {
            assert!(it.is_valid(), "{context}");
            assert_eq!(text(it.key()), text(key), "{context}");
        }
        None => assert!(!it.is_valid(), "{context}"),
    }
}

/// What the points of the metric `name` that carry `attributes` add up to, at
/// a collection of `reader`: the values of a counter or an up-down counter, or
/// the counts of a histogram.
pub(super) fn collected(reader: &Reader, name: &str, attributes: &[KeyValue]) -> i64 {
    let mut metrics = ResourceMetrics::default();
    reader.collect(&mut metrics).unwrap();
    let mut points: Vec<(Vec<KeyValue>, i64)> = Vec::new();
    for scope in metrics.scope_metrics() {
        for metric in scope.metrics().filter(|metric| metric.name() == name) {
            match metric.data() {
                AggregatedMetrics::U64(MetricData::Sum(sum)) => points.extend(
                    sum.data_points()
                        .map(|p| (p.attributes().cloned().collect(), p.value() as i64)),
                ),
                AggregatedMetrics::I64(MetricData::Sum(sum)) => points.extend(
                    sum.data_points()
                        .map(|p| (p.attributes().cloned().collect(), p.value())),
                ),
                // A latency, in seconds
                AggregatedMetrics::F64(MetricData::Histogram(histogram)) => points.extend(
                    histogram
                        .data_points()
                        .map(|p| (p.attributes().cloned().collect(), p.count() as i64)),
                ),
                AggregatedMetrics::U64(MetricData::Histogram(histogram)) => points.extend(
                    histogram
                        .data_points()
                        .map(|p| (p.attributes().cloned().collect(), p.count() as i64)),
                ),
                data => panic!("{name} is neither a sum nor a histogram: {data:?}"),
            }
        }
    }
    points
        .iter()
        .filter(|(carried, _)| attributes.iter().all(|a| carried.contains(a)))
        .map(|(_, value)| value)
        .sum()
}

/// How the two keys compare in the order of the store.
pub(super) fn compare(kv: &Kv<SimFs>, a: &[u8], b: &[u8]) -> Ordering {
    kv.compare_keys(a, b, &mut Vec::new(), &mut Vec::new())
}

pub(super) fn encoded(encoder: Encoder, key: &[u8]) -> Vec<u8> {
    encoder.encode(key, &mut Vec::new()).to_vec()
}

pub(super) fn slices(keys: &[Vec<u8>]) -> Vec<&[u8]> {
    keys.iter().map(Vec::as_slice).collect()
}

/// A key, or a value, as text: its ASCII, and its other bytes escaped.
pub(super) fn text(bytes: &[u8]) -> String {
    bytes.escape_ascii().to_string()
}

pub(super) fn texts<K: AsRef<[u8]>>(keys: &[K]) -> Vec<String> {
    keys.iter().map(|key| text(key.as_ref())).collect()
}

/// The error of a visit of a scan, or of the scan.
#[derive(Debug)]
pub(super) enum VisitError {
    Failure,
    Store,
}

impl From<DbError> for VisitError {
    fn from(_: DbError) -> Self {
        VisitError::Store
    }
}

/// A reader of the metrics that the test keeps a handle to, to collect them
/// when it reads them: the provider owns the one it is given.
#[derive(Clone, Debug)]
pub(super) struct Reader(pub(super) Arc<ManualReader>);

impl MetricReader for Reader {
    fn register_pipeline(&self, pipeline: Weak<Pipeline>) {
        self.0.register_pipeline(pipeline);
    }

    fn collect(&self, metrics: &mut ResourceMetrics) -> OTelSdkResult {
        self.0.collect(metrics)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.0.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.0.shutdown_with_timeout(timeout)
    }

    fn temporality(&self, kind: InstrumentKind) -> Temporality {
        self.0.temporality(kind)
    }
}

/// Runs `test` on the runtime of a core, with a factory of stores on a
/// filesystem on disk, in a directory of its own, with the options of Go's
/// `NewFactoryOptionsForTest`. A conversion renames directories, which the
/// simulated filesystem doesn't.
pub(crate) fn on_disk<T>(name: &str, test: impl AsyncFnOnce(Factory<FaultFs>, FaultFs) -> T) -> T {
    let dir = TempDir::new(name);
    crate::tests::logged(|| {
        Runtime::block_on_compio(async |runtime| {
            let fs = FaultFs::default();
            let options = FactoryOptions {
                data_dir: dir.0.join("data"),
                cache_size_mb: 1,
                use_wal: false,
                sync_data: false,
            };
            let factory = Factory::new(StoreEnv::new(fs.clone(), runtime), options);
            test(factory, fs).await
        })
        .unwrap()
    })
}

/// A directory of its own, removed once dropped, for a store on disk.
pub(crate) struct TempDir(pub(crate) PathBuf, OnDisk);

impl TempDir {
    pub(crate) fn new(name: &str) -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("oxia-kv-{name}-{}-{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir, OnDisk::new())
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// An operation of [`FaultFs`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    Create,
    Open,
    Remove,
    Rename,
    List,
    Mkdir,
    SyncDir,
    DiskUsage,
    Lock,
    Len,
    Read,
}

type Hook = Rc<dyn Fn(Op, &Path) -> bool>;

/// The filesystem on disk, whose operations that a hook picks fail, as the Go
/// tests' `errorfs`. A rename is picked by the path it renames.
#[derive(Clone, Default)]
pub(crate) struct FaultFs {
    hook: Rc<RefCell<Option<Hook>>>,
}

impl FaultFs {
    /// Fails the operations for which `hook` holds, from here on.
    pub(crate) fn fail_when(&self, hook: impl Fn(Op, &Path) -> bool + 'static) {
        *self.hook.borrow_mut() = Some(Rc::new(hook));
    }

    /// Fails no operation any more.
    pub(crate) fn heal(&self) {
        *self.hook.borrow_mut() = None;
    }

    fn check(&self, op: Op, path: &Path) -> roble::Result<()> {
        let hook = self.hook.borrow().clone();
        if hook.is_some_and(|hook| hook(op, path)) {
            let error = format!("injected ({op:?}) {}", path.display());
            return Err(roble::Error::Io(io::Error::other(error)));
        }
        Ok(())
    }
}

impl fmt::Debug for FaultFs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FaultFs")
            .field("failing", &self.hook.borrow().is_some())
            .finish()
    }
}

impl Fs for FaultFs {
    type Disk = FaultDisk;
    type Lock = <FileFs as Fs>::Lock;

    async fn create(&self, path: &Path) -> roble::Result<FaultDisk> {
        self.check(Op::Create, path)?;
        let disk = FileFs.create(path).await?;
        Ok(self.disk(path, disk))
    }

    async fn open(&self, path: &Path, access: roble::Access) -> roble::Result<FaultDisk> {
        self.check(Op::Open, path)?;
        let disk = FileFs.open(path, access).await?;
        Ok(self.disk(path, disk))
    }

    async fn remove(&self, path: &Path) -> roble::Result<()> {
        self.check(Op::Remove, path)?;
        FileFs.remove(path).await
    }

    async fn rename(&self, from: &Path, to: &Path) -> roble::Result<()> {
        self.check(Op::Rename, from)?;
        FileFs.rename(from, to).await
    }

    async fn link(&self, from: &Path, to: &Path) -> roble::Result<()> {
        FileFs.link(from, to).await
    }

    async fn list(&self, dir: &Path) -> roble::Result<Vec<roble::DirEntry>> {
        self.check(Op::List, dir)?;
        FileFs.list(dir).await
    }

    async fn mkdir_all(&self, dir: &Path) -> roble::Result<()> {
        self.check(Op::Mkdir, dir)?;
        FileFs.mkdir_all(dir).await
    }

    async fn sync_dir(&self, dir: &Path) -> roble::Result<()> {
        self.check(Op::SyncDir, dir)?;
        FileFs.sync_dir(dir).await
    }

    async fn disk_usage(&self, dir: &Path) -> roble::Result<roble::DiskUsage> {
        self.check(Op::DiskUsage, dir)?;
        FileFs.disk_usage(dir).await
    }

    async fn lock(&self, path: &Path) -> roble::Result<Self::Lock> {
        self.check(Op::Lock, path)?;
        FileFs.lock(path).await
    }
}

impl FaultFs {
    fn disk(&self, path: &Path, disk: roble::FileDisk) -> FaultDisk {
        FaultDisk {
            disk,
            path: path.to_path_buf(),
            fs: self.clone(),
        }
    }
}

/// A file of [`FaultFs`], whose reads fail when its hook picks them.
#[derive(Debug)]
pub(crate) struct FaultDisk {
    disk: roble::FileDisk,
    path: PathBuf,
    fs: FaultFs,
}

impl Disk for FaultDisk {
    type Class = ();

    async fn len(&self) -> roble::Result<u64> {
        self.fs.check(Op::Len, &self.path)?;
        self.disk.len().await
    }

    async fn read(
        &self,
        buf: roble::ReadBuf,
        offset: u64,
        class: (),
    ) -> (roble::Result<()>, roble::ReadBuf) {
        if let Err(e) = self.fs.check(Op::Read, &self.path) {
            return (Err(e), buf);
        }
        self.disk.read(buf, offset, class).await
    }

    async fn write(&self, buf: WriteBuf, offset: u64, class: ()) -> (roble::Result<()>, WriteBuf) {
        self.disk.write(buf, offset, class).await
    }

    async fn sync(&self, class: ()) -> roble::Result<()> {
        self.disk.sync(class).await
    }

    async fn sync_data(&self, class: ()) -> roble::Result<()> {
        self.disk.sync_data(class).await
    }

    async fn set_len(&self, len: u64) -> roble::Result<()> {
        self.disk.set_len(len).await
    }

    async fn close(self) -> roble::Result<()> {
        self.disk.close().await
    }
}

/// The value of the metric `name` of the shard 1 of `namespace`, as the
/// endpoint of the metrics gives it.
pub(crate) fn kv_metric(name: &str, namespace: &str) -> Option<f64> {
    metric(name, &[&format!("oxia_namespace=\"{namespace}\"")])
}

/// The value of the series of the metric `name` whose labels have each of
/// `labels`, written `key="value"`, as the endpoint of the metrics gives it.
pub(crate) fn metric(name: &str, labels: &[&str]) -> Option<f64> {
    oxia_common::metric::gather().lines().find_map(|line| {
        let (series, value) = line.rsplit_once(' ')?;
        let series = series.strip_prefix(name)?.strip_prefix('{')?;
        let matches = labels.iter().all(|label| series.contains(label));
        matches.then(|| value.parse().unwrap())
    })
}
