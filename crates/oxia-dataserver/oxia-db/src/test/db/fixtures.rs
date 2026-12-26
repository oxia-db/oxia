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

use std::fmt;
use std::time::Duration;

use oxia_proto::io::oxia::proto::v1::HashRange;

use super::*;
use crate::DbError;

pub const NAMESPACE: &str = "default";

/// How long the databases of the tests give the reads of clients that stopped to end, as they close.
pub const CLOSE_GRACE: Duration = Duration::from_millis(20);

/// The stores of a test, on a simulated filesystem.
pub struct Stores {
    pub factory: Factory<SimFs>,
    pub fs: SimFs,
    pub runtime: Runtime,
}

/// Opens the database of `shard` of `namespace`, with `encoder`, or with its own without one, and
/// with the notifications enabled, whatever its term, as Go's `NewDB`.
pub async fn open<F: Fs>(
    factory: &Factory<F>,
    namespace: &str,
    shard: i64,
    encoder: Option<Encoder>,
) -> Db<F> {
    let db = factory.open(namespace, shard, encoder).await.unwrap();
    enable_notifications(&db, true);
    db
}

/// The fixtures read a database through any of its handles.
impl<F: Fs> AsRef<DbReader<F>> for Db<F> {
    fn as_ref(&self) -> &DbReader<F> {
        &self.reader
    }
}

impl<F: Fs> AsRef<DbReader<F>> for DbReader<F> {
    fn as_ref(&self) -> &DbReader<F> {
        self
    }
}

impl<F: Fs> Db<F> {
    /// The checksum of the writes, once an entry enabled `FEATURE_DB_CHECKSUM`, or zero.
    pub fn checksum(&self) -> Checksum {
        self.checksum
    }
}

/// Enables the notifications of the writes of `db` from now on, or disables them, as a term does.
pub fn enable_notifications<F: Fs>(db: &Db<F>, enabled: bool) {
    db.reader.inner.notifications_tracker.set_enabled(enabled);
}

/// Enables `feature`, for the writes of `db` from now on, without an entry that enables it.
pub fn enable_feature<F: Fs>(db: &Db<F>, feature: Feature) {
    db.reader.inner.enable_feature(feature);
}

/// Records `term`, with its `config`, at the time `timestamp`.
pub async fn record_term<F: Fs>(
    db: &mut Db<F>,
    term: i64,
    config: &TermConfig,
    timestamp: u64,
) -> Result<(), DbError> {
    let term = Term {
        number: term,
        config: config.clone(),
    };
    db.set_term(&term, timestamp).await
}

/// Makes `db`, which holds the records of a parent, the database of its split child of `range`, as
/// the install of a snapshot of the parent does.
pub async fn split<F: Fs>(db: &mut Db<F>, range: &SplitRange) -> Result<(), DbError> {
    db.keep_range(range, 0).await
}

/// The term that the store of `db` records, with its configuration.
pub async fn stored_term<F: Fs>(db: &impl AsRef<DbReader<F>>) -> Result<Term, DbError> {
    read_term(&db.as_ref().inner.kv, &mut GetBuf::new()).await
}

/// The checksum of the writes, as the store of `db` records it, or zero without any.
pub async fn stored_checksum<F: Fs>(db: &impl AsRef<DbReader<F>>) -> Checksum {
    let checksum = read_number(&db.as_ref().inner.kv, CHECKSUM_KEY, &mut GetBuf::new()).await;
    Checksum(checksum.unwrap().unwrap_or(0) as u32)
}

/// The offset of the last entry applied, as the store of `db` records it.
pub async fn commit_offset<F: Fs>(db: &impl AsRef<DbReader<F>>) -> i64 {
    let kv = &db.as_ref().inner.kv;
    let offset = read_number(kv, COMMIT_OFFSET_KEY, &mut GetBuf::new()).await;
    offset.unwrap().unwrap_or(INVALID_OFFSET)
}

pub async fn assert_read_failures<T: PartialEq + std::fmt::Debug>(
    stores: &Stores,
    read: impl AsyncFn(&Db<SimFs>) -> Result<T, DbError>,
) {
    let open = async || open(&stores.cold_factory(), NAMESPACE, 1, None).await;
    let db = open().await;
    let expected = read(&db).await.unwrap();
    db.close().await.unwrap();

    let mut failures = 0;
    for n in 1.. {
        let db = open().await;
        let ops = stores.fs.ops();
        stores.fs.fail_at(n);
        let result = read(&db).await;
        stores.fs.stop_failing();
        let failed = stores.fs.ops() - ops >= n;
        match result {
            Ok(found) => assert_eq!(found, expected, "{n}"),
            Err(err) => {
                assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                failures += 1;
            }
        }
        db.close().await.unwrap();
        if !failed {
            break;
        }
    }
    assert!(failures > 0);
}

impl Stores {
    /// Opens the database of shard 1, with `encoder`.
    pub async fn open(&self, encoder: Encoder) -> Db<SimFs> {
        open(&self.factory, NAMESPACE, 1, Some(encoder)).await
    }

    /// Opens the database of shard 1, which keeps its notifications for `retention`.
    pub async fn open_keeping(&self, retention: Duration) -> Db<SimFs> {
        let mut factory = self.cold_factory();
        factory.config.notifications_retention = retention;
        open(&factory, NAMESPACE, 1, Some(Encoder::Natural)).await
    }

    /// A factory of its own over the same files, whose caches are empty: the
    /// reads of its stores wait on the disk, and fail when it fails.
    pub fn cold_factory(&self) -> Factory<SimFs> {
        cold(&self.factory)
    }
}

/// Runs `test` in a simulation, on stores with the options of Go's
/// `NewFactoryOptionsForTest`: without a log of their own, since the data
/// server's log holds the writes. A commit reads and writes no file.
pub fn simulate(test: impl AsyncFn(Stores) + Send + Sync + 'static) {
    simulate_stores(false, test);
}

/// Runs `test` in a simulation, on stores that keep a log of their writes: a
/// failure of the filesystem fails a commit.
pub fn simulate_with_wal(test: impl AsyncFn(Stores) + Send + Sync + 'static) {
    simulate_stores(true, test);
}

/// Runs `test` on compio, on stores that keep a log of their writes
/// if `use_wal`, as [`simulate_with_wal`], or else as [`simulate`].
pub fn simulate_stores(use_wal: bool, test: impl AsyncFn(Stores) + Send + Sync + 'static) {
    let test = Arc::new(test);
    Runtime::block_on_compio(|runtime| {
        let test = Arc::clone(&test);
        async move { test(Stores::new(runtime, use_wal)).await }
    })
    .expect("compio starts");
}

impl Stores {
    /// The stores on a new simulated filesystem, read and written on `runtime`.
    pub fn new(runtime: Runtime, use_wal: bool) -> Self {
        let fs = SimFs::new();
        let config = FactoryConfig {
            cache_size_mb: 1,
            close_grace: CLOSE_GRACE,
            ..FactoryConfig::default()
        };
        let wal = if use_wal { Wal::Synced } else { Wal::Off };
        Self {
            factory: Factory {
                wal,
                ..Factory::new(fs.clone(), runtime.clone(), config)
            },
            fs,
            runtime,
        }
    }
}

/// Why a write has no response.
#[derive(Debug)]
pub enum WriteFailure {
    /// It was rejected, and recorded as applied.
    Rejected(Rejection),
    /// It failed, and changed nothing.
    Failed(DbError),
}

impl fmt::Display for WriteFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WriteFailure::Rejected(rejection) => rejection.fmt(f),
            WriteFailure::Failed(error) => error.fmt(f),
        }
    }
}

/// Applies `request`, a write of the term of the shard, at `offset` and at the time
/// `timestamp`, and writes what it did to `response`.
pub async fn process_write<F: Fs>(
    db: &mut Db<F>,
    request: WriteRequestView<'_>,
    offset: i64,
    timestamp: u64,
    response: &mut WriteResponse,
) -> Result<Applied, DbError> {
    let filter = db.reader.inner.deferred_split_filter();
    db.process_write(request, offset, timestamp, filter.as_deref(), response)
        .await
}

/// Applies `request`, a write of the term of the shard, at `offset` and at the time
/// `timestamp`, and returns its response.
pub async fn write_at<F: Fs>(
    db: &mut Db<F>,
    request: &WriteRequest,
    offset: i64,
    timestamp: u64,
) -> Result<WriteResponse, WriteFailure> {
    let bytes = request.encode_to_vec();
    let view = WriteRequestView::decode_view(&bytes).unwrap();
    let mut response = WriteResponse::default();
    match process_write(db, view, offset, timestamp, &mut response).await {
        Ok(Applied::Done) => Ok(response),
        Ok(Applied::Rejected(rejection)) => Err(WriteFailure::Rejected(rejection)),
        Ok(Applied::Control(_)) => unreachable!("a write request"),
        Err(error) => Err(WriteFailure::Failed(error)),
    }
}

/// Applies `request` at `offset`, at the time 0.
pub async fn write<F: Fs>(
    db: &mut Db<F>,
    request: &WriteRequest,
    offset: i64,
) -> Result<WriteResponse, WriteFailure> {
    write_at(db, request, offset, 0).await
}

/// Applies `request` at `offset` to a split child, as its parent applied it.
pub async fn write_of_parent<F: Fs>(
    db: &mut Db<F>,
    request: &WriteRequest,
    offset: i64,
) -> WriteResponse {
    let bytes = request.encode_to_vec();
    let view = WriteRequestView::decode_view(&bytes).unwrap();
    let mut response = WriteResponse::default();
    let written = db.process_write(view, offset, 0, None, &mut response).await;
    assert_eq!(written.unwrap(), Applied::Done);
    response
}

/// Applies `entry`, the one after the last applied, as a follower does.
pub async fn follow<F: Fs>(db: &mut Db<F>, entry: &LogEntry) -> Result<Applied, DbError> {
    db.apply(&view(entry), None, None).await
}

/// Applies `entry`, as a follower does, with the hash range `range` that the stream of its
/// leader gives, if any. Its offset can be any, as in the tests ported from Go.
pub async fn apply<F: Fs>(
    db: &mut Db<F>,
    entry: &LogEntry,
    range: Option<&HashRange>,
) -> Result<Applied, DbError> {
    apply_answered(db, entry, range, &mut WriteResponse::default()).await
}

/// Applies `entry` as [`apply`], and writes the response of its write to `response`, as a leader
/// does.
pub async fn apply_answered<F: Fs>(
    db: &mut Db<F>,
    entry: &LogEntry,
    range: Option<&HashRange>,
    response: &mut WriteResponse,
) -> Result<Applied, DbError> {
    db.apply_entry(&view(entry), range, response).await
}

/// Applies the control request `request` at `offset`, at the time `timestamp`.
pub async fn control_at(
    db: &mut Db<SimFs>,
    request: &ControlRequest,
    offset: i64,
    timestamp: u64,
) -> Result<Checksum, DbError> {
    let bytes = request.encode_to_vec();
    let view = ControlRequestView::decode_view(&bytes).unwrap();
    db.process_control_request(view, offset, timestamp).await
}

/// Enables `features` with a control request at `offset`.
pub async fn enable_features(
    db: &mut Db<SimFs>,
    features: &[Feature],
    offset: i64,
) -> Result<Checksum, DbError> {
    control_at(db, &feature_enable(features), offset, 0).await
}

/// Reads what `request` asks for.
pub async fn get<F: Fs>(
    db: &impl AsRef<DbReader<F>>,
    request: &GetRequest,
) -> Result<GetResponse, DbError> {
    let bytes = request.encode_to_vec();
    let view = GetRequestView::decode_view(&bytes).unwrap();
    let (mut buf, mut response) = (GetBuf::new(), GetResponse::default());
    let read = db.as_ref().inner.get(&view, &mut buf, &mut response);
    read.await?;
    Ok(response)
}

/// The status of the record of `key`.
pub async fn status_of<F: Fs>(db: &Db<F>, key: &str) -> Status {
    let response = get(db, &get_by(key, KeyComparisonType::EQUAL))
        .await
        .unwrap();
    response.status.as_known().unwrap()
}

/// The keys that `request` lists, as text.
pub async fn list<F: Fs>(db: &impl AsRef<DbReader<F>>, request: &ListRequest) -> Vec<String> {
    let bytes = request.encode_to_vec();
    let view = ListRequestView::decode_view(&bytes).unwrap();
    let mut it = db.as_ref().list_records(&view).await.unwrap();
    let mut keys = Vec::new();
    while it.is_valid() {
        keys.push(text(it.key()));
        it.next().await.unwrap();
    }
    keys
}

/// The keys of the database, as the request of a list without its bounds
/// lists them.
pub async fn list_all(db: &Db<SimFs>) -> Vec<String> {
    list(db, &ListRequest::default()).await
}

/// The records that `request` scans.
pub async fn range_scan(db: &Db<SimFs>, request: &RangeScanRequest) -> Vec<GetResponse> {
    let bytes = request.encode_to_vec();
    let view = RangeScanRequestView::decode_view(&bytes).unwrap();
    let mut it = db.reader.scan_records(&view).await.unwrap();
    let mut records = Vec::new();
    while it.is_valid() {
        let mut record = GetResponse::default();
        it.record(&mut record).unwrap();
        records.push(record);
        it.next().await.unwrap();
    }
    records
}

/// The keys of the records that `request` scans, as text, or the error of the
/// scan.
pub async fn scan_keys(
    db: &Db<SimFs>,
    request: &RangeScanRequestView<'_>,
) -> Result<Vec<String>, DbError> {
    let mut it = db.reader.scan_records(request).await?;
    let mut record = GetResponse::default();
    let mut keys = Vec::new();
    while it.is_valid() {
        it.record(&mut record)?;
        keys.push(text(record.key.as_deref().unwrap()));
        it.next().await?;
    }
    Ok(keys)
}

/// Applies the write of the sequential put `put` at `offset`, and returns the
/// key that the put generated, or why the write was rejected.
pub async fn sequential_key(
    db: &mut Db<SimFs>,
    put: PutRequest,
    offset: i64,
) -> Result<String, Rejection> {
    match write(db, &puts(vec![put]), offset).await {
        Ok(response) => {
            assert_eq!(status(response.puts[0].status), Status::OK);
            Ok(text(response.puts[0].key.as_deref().unwrap()))
        }
        Err(WriteFailure::Rejected(rejection)) => Err(rejection),
        Err(WriteFailure::Failed(err)) => panic!("{err}"),
    }
}

/// `key`, or an empty key if its sequential put was rejected for its key.
pub fn key_or_empty(key: Result<String, Rejection>) -> String {
    match key {
        Ok(key) => key,
        Err(Rejection::InvalidSequentialKey(_)) => String::new(),
        Err(rejection) => panic!("{rejection}"),
    }
}

/// Puts `value` in `key` as it is, past the database, as Go's `putRawKey`.
pub async fn put_raw<F: Fs>(db: &impl AsRef<DbReader<F>>, key: &[u8], value: &[u8]) {
    let mut batch = db.as_ref().inner.kv.write_batch();
    batch.put(key, value).unwrap();
    batch.commit().await.unwrap();
}

/// Every record of the store, internal ones included, with its value as it
/// is stored, in the order of the store.
pub async fn dump(db: &Db<SimFs>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut it = db
        .reader
        .inner
        .kv
        .range_scan(b"", b"", IteratorConfig::SHOW_INTERNAL_KEYS)
        .await
        .unwrap();
    let mut records = Vec::new();
    while it.is_valid() {
        records.push((it.key().to_vec(), it.value().to_vec()));
        it.next().await.unwrap();
    }
    records
}

/// Records a notification batch in a table of its own, after the tables of
/// the records that a test reads: opening the database reads the last batch,
/// rather than a block of those records, which stay out of its cache.
pub async fn flush_notification_batch(db: &mut Db<SimFs>) {
    write(db, &WriteRequest::default(), 0).await.unwrap();
    db.reader.inner.kv.flush().await.unwrap();
}

/// Whether the store holds `key`, as Go's `keyExists`.
pub async fn key_exists<F: Fs>(db: &impl AsRef<DbReader<F>>, key: &[u8]) -> bool {
    stored_value(db, key).await.is_some()
}

/// The value of `key` as it is stored, or `None` if the store doesn't hold
/// it.
pub async fn stored_value<F: Fs>(db: &impl AsRef<DbReader<F>>, key: &[u8]) -> Option<Vec<u8>> {
    let config = IteratorConfig::SHOW_INTERNAL_KEYS;
    let mut buf = GetBuf::new();
    let kv = &db.as_ref().inner.kv;
    let found = kv.get(key, Comparison::Equal, config, &mut buf).await;
    found.unwrap().then(|| buf.value().to_vec())
}

/// Polls `future` once: a read that the cache serves, and a commit without a
/// log, complete without waiting.
pub fn poll_now<F: Future>(future: F) -> Poll<F::Output> {
    pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}

/// The notification batch that the write at `offset` recorded, if it is
/// stored, as Go's `readNotificationBatch`.
pub async fn notification_batch<F: Fs>(
    db: &impl AsRef<DbReader<F>>,
    offset: i64,
) -> Option<NotificationBatch> {
    let batch = stored_value(db, &batch_key(offset)).await?;
    Some(NotificationBatch::decode_from_slice(&batch).unwrap())
}

/// The offset of the first notification batch retained, or -1 if none is, as
/// Go's `firstNotification`: it reads from the batch after the last one that
/// the retention deleted, which waits once every batch is deleted.
pub async fn first_notification(db: &Db<SimFs>) -> i64 {
    let mut reader = db
        .reader()
        .notifications(db.reader().trimmed_notifications_offset());
    match read_notifications(&mut reader).await.unwrap() {
        Some(batches) => batches[0].offset,
        None => -1,
    }
}

/// Reads the next batches of `reader` as Go's `ReadNextNotifications` does,
/// and decodes them as the clients get them, as Go's `readNotifications`, or
/// returns `None` where that read waits, rather than wait.
pub async fn read_notifications<F: Fs>(
    reader: &mut NotificationsReader<F>,
) -> Result<Option<Vec<NotificationBatch>>, DbError> {
    loop {
        match poll_now(reader.wait()) {
            Poll::Pending => return Ok(None),
            Poll::Ready(waited) => waited?,
        }
        if reader.read().await? {
            break;
        }
    }
    let decoded = reader
        .batches
        .iter()
        .map(|(offset, bytes)| {
            let batch = NotificationBatch::decode_from_slice(bytes).unwrap();
            assert_eq!(batch.offset, offset);
            batch
        })
        .collect();
    Ok(Some(decoded))
}

/// Applies at `offset` a put of the key `k<offset>`, as Go's
/// `writeNotification`.
pub async fn write_notification(db: &mut Db<SimFs>, offset: i64) {
    let request = puts(vec![put(format!("k{offset}"), "v")]);
    write(db, &request, offset).await.unwrap();
}

/// The text that a subscriber of the tests logs: each writer that it makes
/// appends to it.
#[derive(Clone, Default)]
pub struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    pub fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A waker that counts the times it wakes.
#[derive(Debug, Default)]
pub struct WakeCounter(AtomicUsize);

impl WakeCounter {
    pub fn count(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

impl Wake for WakeCounter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

pub struct Lcg(pub u64);

impl Lcg {
    pub fn below(&mut self, bound: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % bound
    }
}

/// Runs `test` once on compio, on stores that keep a log of their
/// writes if `use_wal`, and returns what it computes: for a test that compares
/// the results of several runs.
pub fn compute<T: 'static>(use_wal: bool, test: impl AsyncFnOnce(Stores) -> T + 'static) -> T {
    Runtime::block_on_compio(|runtime| async move { test(Stores::new(runtime, use_wal)).await })
        .expect("compio starts")
}
