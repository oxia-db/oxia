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

use oxia_key::url::path_escape;
use oxia_proto::io::oxia::proto::v1::HashRange;
use oxia_proto::proto::__buffa::oneof::log_entry_value;
use oxia_proto::proto::WriteRequests;
use oxia_proto::replication::LogEntryView;

use super::*;
use crate::DbError;

pub const NAMESPACE: &str = "default";

/// The stores of a test, on a simulated filesystem.
pub struct Stores {
    pub factory: Factory<SimFs>,
    pub fs: SimFs,
    pub runtime: Runtime,
    pub env: StoreEnv<SimFs>,
    options: FactoryOptions,
}

pub async fn assert_read_failures<T: PartialEq + std::fmt::Debug>(
    stores: &Stores,
    read: impl AsyncFn(&Db<SimFs>) -> Result<T, DbError>,
) {
    let open = async || {
        Db::open(&stores.cold_factory(), NAMESPACE, 1, None)
            .await
            .unwrap()
    };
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
        Db::open(&self.factory, NAMESPACE, 1, Some(encoder))
            .await
            .unwrap()
    }

    /// A factory of its own over the same files, whose caches are empty: the
    /// reads of its stores wait on the disk, and fail when it fails.
    pub fn cold_factory(&self) -> Factory<SimFs> {
        Factory::new(self.env.clone(), self.options.clone())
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
        let env = StoreEnv::new(fs.clone(), runtime.clone());
        let options = FactoryOptions {
            data_dir: "data".into(),
            cache_size_mb: 1,
            use_wal,
            sync_data: use_wal,
        };
        Self {
            factory: Factory::new(env.clone(), options.clone()),
            fs,
            runtime,
            env,
            options,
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
    db: &Db<F>,
    request: WriteRequestView<'_>,
    offset: i64,
    timestamp: u64,
    response: &mut WriteResponse,
) -> Result<Written, DbError> {
    let filter = db.deferred_split_filter();
    let mut scratch = db.scratch.lock().await;
    let filter = filter.as_deref();
    db.process_write(request, offset, timestamp, filter, &mut scratch, response)
        .await
}

/// Applies `request`, a write of the term of the shard, at `offset` and at the time
/// `timestamp`, and returns its response.
pub async fn write_at<F: Fs>(
    db: &Db<F>,
    request: &WriteRequest,
    offset: i64,
    timestamp: u64,
) -> Result<WriteResponse, WriteFailure> {
    let bytes = request.encode_to_vec();
    let view = WriteRequestView::decode_view(&bytes).unwrap();
    let mut response = WriteResponse::default();
    match process_write(db, view, offset, timestamp, &mut response).await {
        Ok(Written::Done) => Ok(response),
        Ok(Written::Rejected(rejection)) => Err(WriteFailure::Rejected(rejection)),
        Ok(Written::Control(_)) => unreachable!("a write request"),
        Err(error) => Err(WriteFailure::Failed(error)),
    }
}

/// Applies `request` at `offset`, at the time 0.
pub async fn write<F: Fs>(
    db: &Db<F>,
    request: &WriteRequest,
    offset: i64,
) -> Result<WriteResponse, WriteFailure> {
    write_at(db, request, offset, 0).await
}

/// Applies `request` at `offset` to a split child, as its parent applied it.
pub async fn write_of_parent<F: Fs>(
    db: &Db<F>,
    request: &WriteRequest,
    offset: i64,
) -> WriteResponse {
    let bytes = request.encode_to_vec();
    let view = WriteRequestView::decode_view(&bytes).unwrap();
    let mut response = WriteResponse::default();
    let mut scratch = db.scratch.lock().await;
    let written = db.process_write(view, offset, 0, None, &mut scratch, &mut response);
    assert_eq!(written.await.unwrap(), Written::Done);
    response
}

/// Applies `entry`, as a follower does, with the hash range `range` that the stream of its
/// leader gives, if any.
pub async fn apply<F: Fs>(
    db: &Db<F>,
    entry: &LogEntry,
    range: Option<&HashRange>,
) -> Result<Written, DbError> {
    db.apply(&view(entry), range, &mut WriteResponse::default())
        .await
}

/// `entry`, as a cursor of the log reads it.
pub fn view(entry: &LogEntry) -> LogEntryView<'_> {
    LogEntryView {
        term: entry.term,
        offset: entry.offset,
        value: &entry.value,
        timestamp: entry.timestamp,
        ..LogEntryView::default()
    }
}

/// The log entry at `offset` of the write `request`, as the leader of the term 1 writes it.
pub fn write_entry(offset: i64, request: WriteRequest) -> LogEntry {
    let requests = WriteRequests {
        writes: vec![request],
        ..Default::default()
    };
    log_entry(offset, requests.into())
}

/// The log entry at `offset` of the control request `request`, as the leader of the term 1
/// writes it.
pub fn control_entry(offset: i64, request: ControlRequest) -> LogEntry {
    log_entry(offset, request.into())
}

fn log_entry(offset: i64, value: Option<log_entry_value::Value>) -> LogEntry {
    let value = LogEntryValue {
        value,
        ..Default::default()
    };
    LogEntry {
        term: 1,
        offset,
        value: value.encode_to_vec(),
        ..Default::default()
    }
}

/// Applies the control request `request` at `offset`, at the time `timestamp`.
pub async fn control_at(
    db: &Db<SimFs>,
    request: &ControlRequest,
    offset: i64,
    timestamp: u64,
) -> Result<Checksum, DbError> {
    let bytes = request.encode_to_vec();
    let view = ControlRequestView::decode_view(&bytes).unwrap();
    let mut scratch = db.scratch.lock().await;
    db.process_control_request(view, offset, timestamp, &mut scratch)
        .await
}

/// Enables `features` with a control request at `offset`.
pub async fn enable_features(
    db: &Db<SimFs>,
    features: &[Feature],
    offset: i64,
) -> Result<Checksum, DbError> {
    control_at(db, &feature_enable(features), offset, 0).await
}

/// The control request that enables `features`.
pub fn feature_enable(features: &[Feature]) -> ControlRequest {
    let features = features.iter().map(|&feature| feature.into()).collect();
    ControlRequest {
        value: FeatureEnableRequest {
            features,
            ..Default::default()
        }
        .into(),
        ..Default::default()
    }
}

/// Reads what `request` asks for.
pub async fn get<F: Fs>(db: &Db<F>, request: &GetRequest) -> Result<GetResponse, DbError> {
    let bytes = request.encode_to_vec();
    let view = GetRequestView::decode_view(&bytes).unwrap();
    let mut response = GetResponse::default();
    db.get(&view, &mut GetBuf::new(), &mut response).await?;
    Ok(response)
}

/// The request of the record of `key`, with its value.
pub fn get_value(key: &str) -> GetRequest {
    GetRequest {
        key: key.into(),
        include_value: true,
        ..Default::default()
    }
}

/// The request of the record that `comparison` finds from `key`.
pub fn get_by(key: &str, comparison: KeyComparisonType) -> GetRequest {
    GetRequest {
        key: key.into(),
        comparison_type: comparison.into(),
        ..Default::default()
    }
}

/// The status of the record of `key`.
pub async fn status_of(db: &Db<SimFs>, key: &str) -> Status {
    let response = get(db, &get_by(key, KeyComparisonType::EQUAL))
        .await
        .unwrap();
    response.status.as_known().unwrap()
}

/// The keys that `request` lists, as text.
pub async fn list<F: Fs>(db: &Db<F>, request: &ListRequest) -> Vec<String> {
    let bytes = request.encode_to_vec();
    let view = ListRequestView::decode_view(&bytes).unwrap();
    let mut it = db.list_records(&view).await.unwrap();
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

/// The request of a list of the keys from `start` up to `end`.
pub fn list_range(start: &str, end: &str) -> ListRequest {
    ListRequest {
        start_inclusive: start.into(),
        end_exclusive: end.into(),
        ..Default::default()
    }
}

/// The records that `request` scans.
pub async fn range_scan(db: &Db<SimFs>, request: &RangeScanRequest) -> Vec<GetResponse> {
    let bytes = request.encode_to_vec();
    let view = RangeScanRequestView::decode_view(&bytes).unwrap();
    let mut it = db.scan_records(&view).await.unwrap();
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
    let mut it = db.scan_records(request).await?;
    let mut record = GetResponse::default();
    let mut keys = Vec::new();
    while it.is_valid() {
        it.record(&mut record)?;
        keys.push(text(record.key.as_deref().unwrap()));
        it.next().await?;
    }
    Ok(keys)
}

/// The request of a range scan of the records from `start` up to `end`.
pub fn scan_range(start: &str, end: &str) -> RangeScanRequest {
    RangeScanRequest {
        start_inclusive: start.into(),
        end_exclusive: end.into(),
        ..Default::default()
    }
}

/// The keys of `records`, as text.
pub fn keys_of(records: &[GetResponse]) -> Vec<String> {
    let keys = records.iter().map(|record| record.key.as_deref().unwrap());
    keys.map(text).collect()
}

/// The value of `record`, as text.
pub fn value_of(record: &GetResponse) -> String {
    text(record.value.as_deref().unwrap())
}

/// The status of each put of `response`, with the version id and the
/// modifications count of the put if it has a version.
pub fn put_results(response: &WriteResponse) -> Vec<(Status, Option<(i64, i64)>)> {
    let result = |put: &PutResponse| {
        let version = put.version.as_option();
        let version = version.map(|version| (version.version_id, version.modifications_count));
        (status(put.status), version)
    };
    response.puts.iter().map(result).collect()
}

/// The status of each put of `response`.
pub fn put_statuses(response: &WriteResponse) -> Vec<Status> {
    response.puts.iter().map(|put| status(put.status)).collect()
}

/// The status of each deletion of `response`.
pub fn delete_statuses(response: &WriteResponse) -> Vec<Status> {
    response
        .deletes
        .iter()
        .map(|delete| status(delete.status))
        .collect()
}

/// The status of each range deletion of `response`.
pub fn delete_range_statuses(response: &WriteResponse) -> Vec<Status> {
    response
        .delete_ranges
        .iter()
        .map(|range| status(range.status))
        .collect()
}

/// `status`, which is a known one.
pub fn status(status: EnumValue<Status>) -> Status {
    status.as_known().unwrap()
}

pub fn puts(puts: Vec<PutRequest>) -> WriteRequest {
    WriteRequest {
        puts,
        ..Default::default()
    }
}

pub fn put(key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> PutRequest {
    PutRequest {
        key: key.as_ref().to_vec(),
        value: value.as_ref().to_vec(),
        ..Default::default()
    }
}

/// A put of the value "0" whose key the sequence of `key` generates, with
/// the partition key "x".
pub fn sequential(key: &str, deltas: &[u64]) -> PutRequest {
    PutRequest {
        partition_key: Some(b"x".to_vec()),
        sequence_key_delta: deltas.to_vec(),
        ..put(key, "0")
    }
}

/// Applies the write of the sequential put `put` at `offset`, and returns the
/// key that the put generated, or why the write was rejected.
pub async fn sequential_key(
    db: &Db<SimFs>,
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

/// The key of the sequence of `prefix` with `values`.
pub fn seq_key(prefix: &str, values: &[u64]) -> String {
    values.iter().fold(prefix.to_string(), |key, value| {
        format!("{key}-{value:020}")
    })
}

/// `key`, or an empty key if its sequential put was rejected for its key.
pub fn key_or_empty(key: Result<String, Rejection>) -> String {
    match key {
        Ok(key) => key,
        Err(Rejection::InvalidSequentialKey(_)) => String::new(),
        Err(rejection) => panic!("{rejection}"),
    }
}

pub fn delete(key: &str) -> DeleteRequest {
    DeleteRequest {
        key: key.into(),
        ..Default::default()
    }
}

pub fn delete_range(start: &str, end: &str) -> DeleteRangeRequest {
    DeleteRangeRequest {
        start_inclusive: start.into(),
        end_exclusive: end.into(),
        ..Default::default()
    }
}

/// The secondary index `name` of a put, with the key `key`.
pub fn index(name: &str, key: &str) -> SecondaryIndex {
    SecondaryIndex {
        index_name: name.into(),
        secondary_key: key.into(),
        ..Default::default()
    }
}

/// Puts `value` in `key` as it is, past the database, as Go's `putRawKey`.
pub async fn put_raw(db: &Db<SimFs>, key: &[u8], value: &[u8]) {
    let mut batch = db.kv.write_batch();
    batch.put(key, value).unwrap();
    batch.commit().await.unwrap();
}

/// The bytes of a storage entry that holds `value`, as Go's `marshalEntry`.
pub fn entry_of(value: &str) -> Vec<u8> {
    StorageEntry {
        value: value.into(),
        ..Default::default()
    }
    .encode_to_vec()
}

/// Every record of the store, internal ones included, with its value as it
/// is stored, in the order of the store.
pub async fn dump(db: &Db<SimFs>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut it = db
        .kv
        .range_scan(b"", b"", IteratorOpts::SHOW_INTERNAL_KEYS)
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
pub async fn flush_notification_batch(db: &Db<SimFs>) {
    write(db, &WriteRequest::default(), 0).await.unwrap();
    db.kv.flush().await.unwrap();
}

/// Whether the store holds `key`, as Go's `keyExists`.
pub async fn key_exists(db: &Db<SimFs>, key: &[u8]) -> bool {
    stored_value(db, key).await.is_some()
}

/// The value of `key` as it is stored, or `None` if the store doesn't hold
/// it.
pub async fn stored_value(db: &Db<SimFs>, key: &[u8]) -> Option<Vec<u8>> {
    let opts = IteratorOpts::SHOW_INTERNAL_KEYS;
    let mut buf = GetBuf::new();
    let found = db
        .kv
        .get(key, Comparison::Equal, opts, &mut buf)
        .await
        .unwrap();
    found.then(|| buf.value().to_vec())
}

/// Polls `future` once: a read that the cache serves, and a commit without a
/// log, complete without waiting.
pub fn poll_now<F: Future>(future: F) -> Poll<F::Output> {
    pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}

/// The notification batch that the write at `offset` recorded, if it is
/// stored, as Go's `readNotificationBatch`.
pub async fn notification_batch<F: Fs>(db: &Db<F>, offset: i64) -> Option<NotificationBatch> {
    let mut buf = GetBuf::new();
    let opts = IteratorOpts::SHOW_INTERNAL_KEYS;
    let key = batch_key(offset);
    let found = db
        .kv
        .get(&key, Comparison::Equal, opts, &mut buf)
        .await
        .unwrap();
    found.then(|| NotificationBatch::decode_from_slice(buf.value()).unwrap())
}

/// The key of the notification batch of the write at `offset`.
pub fn batch_key(offset: i64) -> Vec<u8> {
    let mut key = Vec::new();
    notification_key(offset, &mut key);
    key
}

/// A notification of a batch: its key, type, version id and range end.
type NotificationOf = (String, NotificationType, Option<i64>, Option<String>);

/// The shard, the offset and the time of `batch`, then its notifications.
pub fn summary(batch: &NotificationBatch) -> (i64, i64, u64, Vec<NotificationOf>) {
    let notification = |entry: &NotificationEntry| {
        let key = text(entry.key.as_deref().unwrap_or_default());
        let notification = &entry.value;
        let range_last = notification.key_range_last.as_deref().map(text);
        let kind = notification.r#type.as_known().unwrap();
        (key, kind, notification.version_id, range_last)
    };
    let notifications = batch.notifications.iter().map(notification).collect();
    (batch.shard, batch.offset, batch.timestamp, notifications)
}

/// The offset of the first notification batch retained, or -1 if none is, as
/// Go's `firstNotification`: it reads from the batch after the last one that
/// the retention deleted, which waits once every batch is deleted.
pub async fn first_notification(db: &Db<SimFs>) -> i64 {
    let mut reader = db.notifications_reader(db.trimmed_notifications_offset() + 1);
    match read_notifications(db, &mut reader).await.unwrap() {
        Some(batches) => batches[0].offset,
        None => -1,
    }
}

/// Reads the next batches of `reader` as Go's `ReadNextNotifications` does,
/// and decodes them as the clients get them, as Go's `readNotifications`, or
/// returns `None` where that read waits, rather than wait.
pub async fn read_notifications<F: Fs>(
    db: &Db<F>,
    reader: &mut NotificationsReader,
) -> Result<Option<Vec<NotificationBatch>>, DbError> {
    let mut batches = NotificationBatches::default();
    loop {
        match poll_now(reader.wait()) {
            Poll::Pending => return Ok(None),
            Poll::Ready(waited) => waited?,
        }
        if db.read_next_notifications(reader, &mut batches).await? {
            break;
        }
    }
    let decoded = batches
        .iter()
        .map(|(offset, bytes)| {
            let batch = NotificationBatch::decode_from_slice(bytes).unwrap();
            assert_eq!(batch.offset, offset);
            batch
        })
        .collect();
    Ok(Some(decoded))
}

/// The offsets of `batches`.
pub fn offsets(batches: &[NotificationBatch]) -> Vec<i64> {
    batches.iter().map(|batch| batch.offset).collect()
}

/// Applies at `offset` a put of the key `k<offset>`, as Go's
/// `writeNotification`.
pub async fn write_notification(db: &Db<SimFs>, offset: i64) {
    let request = puts(vec![put(format!("k{offset}"), "v")]);
    write(db, &request, offset).await.unwrap();
}

/// The keys of the notifications of `batch`, as text.
pub fn notification_keys(batch: &NotificationBatch) -> Vec<String> {
    batch
        .notifications
        .iter()
        .map(|entry| text(entry.key.as_deref().unwrap_or_default()))
        .collect()
}

/// The notification of `key` in `batch`.
pub fn find_notification<'a>(batch: &'a NotificationBatch, key: &str) -> Option<&'a Notification> {
    let entry = batch
        .notifications
        .iter()
        .find(|entry| entry.key.as_deref() == Some(key.as_bytes()))?;
    Some(&entry.value)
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

/// A key, or a value, as text: its ASCII, and its other bytes escaped.
pub fn text(bytes: &[u8]) -> String {
    bytes.escape_ascii().to_string()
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

/// The key of the session `id`.
pub fn session_of(id: i64) -> Vec<u8> {
    let mut key = b"__oxia/session/".to_vec();
    if id < 0 {
        key.extend_from_slice(format!("-{:015x}", id.unsigned_abs()).as_bytes());
    } else {
        key.extend_from_slice(format!("{id:016x}").as_bytes());
    }
    key
}

/// The shadow key of the ephemeral record at `key`, of the session `id`.
pub fn shadow_of(id: i64, key: &[u8]) -> Vec<u8> {
    let mut shadow = session_of(id);
    shadow.push(b'/');
    path_escape(key, &mut shadow);
    shadow
}

/// The key of the entry that the index `name`, with the secondary key
/// `secondary_key`, gives the record at `key`.
pub fn index_key_of(key: &[u8], name: &str, secondary_key: &str) -> Vec<u8> {
    let mut entry = format!("__oxia/idx/{name}/{secondary_key}\x01").into_bytes();
    path_escape(key, &mut entry);
    entry
}

/// Ephemeral keys whose escaped form starts with a byte below '/', and above
/// it. With the natural key sorting, the legacy range of the shadow keys of a
/// session only holds the shadow keys of the former.
pub const EPHEMERAL_KEYS_BELOW_SLASH: [&str; 6] =
    ["!bang", "$dollar", "-dash", ".dot", "/x/y", "é"];

pub const EPHEMERAL_KEYS_ABOVE_SLASH: [&str; 8] =
    ["0eph", "9", ":colon", "@at", "A", "_under", "a", "~tilde"];
