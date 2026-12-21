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

use oxia_common::url::path_escape;

use super::*;

pub(crate) const NAMESPACE: &str = "default";

/// The stores of a test, on a simulated filesystem.
pub(crate) struct Stores {
    pub(crate) factory: Factory<SimFs>,
    pub(crate) fs: SimFs,
    pub(crate) runtime: Runtime,
    pub(crate) env: StoreEnv<SimFs>,
    options: FactoryOptions,
}

pub(crate) async fn assert_read_failures<T: PartialEq + std::fmt::Debug>(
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
    pub(crate) async fn open(&self, encoder: Encoder) -> Db<SimFs> {
        Db::open(&self.factory, NAMESPACE, 1, Some(encoder))
            .await
            .unwrap()
    }

    /// A factory of its own over the same files, whose caches are empty: the
    /// reads of its stores wait on the disk, and fail when it fails.
    pub(crate) fn cold_factory(&self) -> Factory<SimFs> {
        Factory::new(self.env.clone(), self.options.clone())
    }
}

/// Runs `test` in a simulation, on stores with the options of Go's
/// `NewFactoryOptionsForTest`: without a log of their own, since the data
/// server's log holds the writes. A commit reads and writes no file.
pub(crate) fn simulate(test: impl AsyncFn(Stores) + Send + Sync + 'static) {
    simulate_stores(false, test);
}

/// Runs `test` in a simulation, on stores that keep a log of their writes: a
/// failure of the filesystem fails a commit.
pub(crate) fn simulate_with_wal(test: impl AsyncFn(Stores) + Send + Sync + 'static) {
    simulate_stores(true, test);
}

/// Runs `test` through [`dst::test`], on stores that keep a log of their writes
/// if `use_wal`, as [`simulate_with_wal`], or else as [`simulate`].
pub(crate) fn simulate_stores(use_wal: bool, test: impl AsyncFn(Stores) + Send + Sync + 'static) {
    let test = Arc::new(test);
    dst::test(|runtime| {
        let test = Arc::clone(&test);
        async move { test(Stores::new(runtime, use_wal)).await }
    });
}

impl Stores {
    /// The stores on a new simulated filesystem, read and written on `runtime`.
    pub(crate) fn new(runtime: Runtime, use_wal: bool) -> Self {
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

/// Applies `request` at `offset`, at the time `timestamp`, with `callback`,
/// and returns its response.
pub(crate) async fn write_with<F: Fs + 'static>(
    db: &Db<F>,
    request: &WriteRequest,
    offset: i64,
    timestamp: u64,
    callback: &mut impl UpdateCallback,
) -> Result<WriteResponse, DbError> {
    let bytes = request.encode_to_vec();
    let view = WriteRequestView::decode_view(&bytes).unwrap();
    let mut response = WriteResponse::default();
    db.process_write(view, offset, timestamp, callback, &mut response)
        .await?;
    Ok(response)
}

/// Applies `request` at `offset`, at the time 0, with the no-op callback.
pub(crate) async fn write<F: Fs + 'static>(
    db: &Db<F>,
    request: &WriteRequest,
    offset: i64,
) -> Result<WriteResponse, DbError> {
    write_with(db, request, offset, 0, &mut NoOpCallback).await
}

/// Applies the control request `request` at `offset`, at the time `timestamp`.
pub(super) async fn control_at(
    db: &Db<SimFs>,
    request: &ControlRequest,
    offset: i64,
    timestamp: u64,
) -> Result<Checksum, DbError> {
    let bytes = request.encode_to_vec();
    let view = ControlRequestView::decode_view(&bytes).unwrap();
    db.process_control_request(view, offset, timestamp, &mut NoOpCallback)
        .await
}

/// Enables `features` with a control request at `offset`.
pub(super) async fn enable_features(
    db: &Db<SimFs>,
    features: &[Feature],
    offset: i64,
) -> Result<Checksum, DbError> {
    control_at(db, &feature_enable(features), offset, 0).await
}

/// The control request that enables `features`.
pub(crate) fn feature_enable(features: &[Feature]) -> ControlRequest {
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
pub(crate) async fn get(db: &Db<SimFs>, request: &GetRequest) -> Result<GetResponse, DbError> {
    let bytes = request.encode_to_vec();
    let view = GetRequestView::decode_view(&bytes).unwrap();
    let mut response = GetResponse::default();
    db.get(&view, &mut GetBuf::new(), &mut response).await?;
    Ok(response)
}

/// The request of the record of `key`, with its value.
pub(crate) fn get_value(key: &str) -> GetRequest {
    GetRequest {
        key: key.into(),
        include_value: true,
        ..Default::default()
    }
}

/// The request of the record that `comparison` finds from `key`.
pub(super) fn get_by(key: &str, comparison: KeyComparisonType) -> GetRequest {
    GetRequest {
        key: key.into(),
        comparison_type: comparison.into(),
        ..Default::default()
    }
}

/// The status of the record of `key`.
pub(crate) async fn status_of(db: &Db<SimFs>, key: &str) -> Status {
    let response = get(db, &get_by(key, KeyComparisonType::EQUAL))
        .await
        .unwrap();
    response.status.as_known().unwrap()
}

/// The keys that `request` lists, as text.
pub(crate) async fn list(db: &Db<SimFs>, request: &ListRequest) -> Vec<String> {
    let bytes = request.encode_to_vec();
    let view = ListRequestView::decode_view(&bytes).unwrap();
    let mut it = db.list(&view).await.unwrap();
    let mut keys = Vec::new();
    while it.is_valid() {
        keys.push(text(it.key()));
        it.next().await.unwrap();
    }
    keys
}

/// The keys of the database, as the request of a list without its bounds
/// lists them.
pub(super) async fn list_all(db: &Db<SimFs>) -> Vec<String> {
    list(db, &ListRequest::default()).await
}

/// The request of a list of the keys from `start` up to `end`.
pub(super) fn list_range(start: &str, end: &str) -> ListRequest {
    ListRequest {
        start_inclusive: start.into(),
        end_exclusive: end.into(),
        ..Default::default()
    }
}

/// The records that `request` scans.
pub(crate) async fn range_scan(db: &Db<SimFs>, request: &RangeScanRequest) -> Vec<GetResponse> {
    let bytes = request.encode_to_vec();
    let view = RangeScanRequestView::decode_view(&bytes).unwrap();
    let mut it = db.range_scan(&view).await.unwrap();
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
pub(super) async fn scan_keys(
    db: &Db<SimFs>,
    request: &RangeScanRequestView<'_>,
) -> Result<Vec<String>, DbError> {
    let mut it = db.range_scan(request).await?;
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
pub(super) fn scan_range(start: &str, end: &str) -> RangeScanRequest {
    RangeScanRequest {
        start_inclusive: start.into(),
        end_exclusive: end.into(),
        ..Default::default()
    }
}

/// The keys of `records`, as text.
pub(super) fn keys_of(records: &[GetResponse]) -> Vec<String> {
    let keys = records.iter().map(|record| record.key.as_deref().unwrap());
    keys.map(text).collect()
}

/// The value of `record`, as text.
pub(super) fn value_of(record: &GetResponse) -> String {
    text(record.value.as_deref().unwrap())
}

/// The status of each put of `response`, with the version id and the
/// modifications count of the put if it has a version.
pub(super) fn put_results(response: &WriteResponse) -> Vec<(Status, Option<(i64, i64)>)> {
    let result = |put: &PutResponse| {
        let version = put.version.as_option();
        let version = version.map(|version| (version.version_id, version.modifications_count));
        (status(put.status), version)
    };
    response.puts.iter().map(result).collect()
}

/// The status of each put of `response`.
pub(crate) fn put_statuses(response: &WriteResponse) -> Vec<Status> {
    response.puts.iter().map(|put| status(put.status)).collect()
}

/// The status of each deletion of `response`.
pub(super) fn delete_statuses(response: &WriteResponse) -> Vec<Status> {
    response
        .deletes
        .iter()
        .map(|delete| status(delete.status))
        .collect()
}

/// The status of each range deletion of `response`.
pub(crate) fn delete_range_statuses(response: &WriteResponse) -> Vec<Status> {
    response
        .delete_ranges
        .iter()
        .map(|range| status(range.status))
        .collect()
}

/// `status`, which is a known one.
pub(crate) fn status(status: EnumValue<Status>) -> Status {
    status.as_known().unwrap()
}

pub(crate) fn puts(puts: Vec<PutRequest>) -> WriteRequest {
    WriteRequest {
        puts,
        ..Default::default()
    }
}

pub(crate) fn put(key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> PutRequest {
    PutRequest {
        key: key.as_ref().to_vec(),
        value: value.as_ref().to_vec(),
        ..Default::default()
    }
}

/// A put of the value "0" whose key the sequence of `key` generates, with
/// the partition key "x".
pub(super) fn sequential(key: &str, deltas: &[u64]) -> PutRequest {
    PutRequest {
        partition_key: Some(b"x".to_vec()),
        sequence_key_delta: deltas.to_vec(),
        ..put(key, "0")
    }
}

/// Applies the write of the sequential put `put` at `offset`, and returns the
/// key that the put generated, or why the write was rejected.
pub(super) async fn sequential_key(
    db: &Db<SimFs>,
    put: PutRequest,
    offset: i64,
) -> Result<String, Rejection> {
    match write(db, &puts(vec![put]), offset).await {
        Ok(response) => {
            assert_eq!(status(response.puts[0].status), Status::OK);
            Ok(text(response.puts[0].key.as_deref().unwrap()))
        }
        Err(DbError::WriteRejected(rejection)) => Err(rejection),
        Err(err) => panic!("{err}"),
    }
}

/// The key of the sequence of `prefix` with `values`.
pub(super) fn seq_key(prefix: &str, values: &[u64]) -> String {
    values.iter().fold(prefix.to_string(), |key, value| {
        format!("{key}-{value:020}")
    })
}

/// `key`, or an empty key if its sequential put was rejected for its key.
pub(super) fn key_or_empty(key: Result<String, Rejection>) -> String {
    match key {
        Ok(key) => key,
        Err(Rejection::InvalidSequentialKey(_)) => String::new(),
        Err(rejection) => panic!("{rejection}"),
    }
}

pub(crate) fn delete(key: &str) -> DeleteRequest {
    DeleteRequest {
        key: key.into(),
        ..Default::default()
    }
}

pub(crate) fn delete_range(start: &str, end: &str) -> DeleteRangeRequest {
    DeleteRangeRequest {
        start_inclusive: start.into(),
        end_exclusive: end.into(),
        ..Default::default()
    }
}

/// The secondary index `name` of a put, with the key `key`.
pub(crate) fn index(name: &str, key: &str) -> SecondaryIndex {
    SecondaryIndex {
        index_name: name.into(),
        secondary_key: key.into(),
        ..Default::default()
    }
}

/// Puts `value` in `key` as it is, past the database, as Go's `putRawKey`.
pub(crate) async fn put_raw(db: &Db<SimFs>, key: &[u8], value: &[u8]) {
    let mut batch = db.kv.write_batch();
    batch.put(key, value).unwrap();
    batch.commit().await.unwrap();
}

/// The bytes of a storage entry that holds `value`, as Go's `marshalEntry`.
pub(crate) fn entry_of(value: &str) -> Vec<u8> {
    StorageEntry {
        value: value.into(),
        ..Default::default()
    }
    .encode_to_vec()
}

/// Every record of the store, internal ones included, with its value as it
/// is stored, in the order of the store.
pub(crate) async fn dump(db: &Db<SimFs>) -> Vec<(Vec<u8>, Vec<u8>)> {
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
pub(super) async fn flush_notification_batch(db: &Db<SimFs>) {
    write(db, &WriteRequest::default(), 0).await.unwrap();
    db.kv.flush().await.unwrap();
}

/// Whether the store holds `key`, as Go's `keyExists`.
pub(crate) async fn key_exists(db: &Db<SimFs>, key: &[u8]) -> bool {
    stored_value(db, key).await.is_some()
}

/// The value of `key` as it is stored, or `None` if the store doesn't hold
/// it.
pub(crate) async fn stored_value(db: &Db<SimFs>, key: &[u8]) -> Option<Vec<u8>> {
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
pub(crate) fn poll_now<F: Future>(future: F) -> Poll<F::Output> {
    pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}

/// The notification batch that the write at `offset` recorded, if it is
/// stored, as Go's `readNotificationBatch`.
pub(crate) async fn notification_batch(db: &Db<SimFs>, offset: i64) -> Option<NotificationBatch> {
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
pub(crate) fn batch_key(offset: i64) -> Vec<u8> {
    let mut key = Vec::new();
    notification_key(offset, &mut key);
    key
}

/// A notification of a batch: its key, type, version id and range end.
type NotificationOf = (String, NotificationType, Option<i64>, Option<String>);

/// The shard, the offset and the time of `batch`, then its notifications.
pub(super) fn summary(batch: &NotificationBatch) -> (i64, i64, u64, Vec<NotificationOf>) {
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
pub(crate) async fn first_notification(db: &Db<SimFs>) -> i64 {
    let mut reader = db.notifications_reader(db.trimmed_notifications_offset() + 1);
    match read_notifications(db, &mut reader).await.unwrap() {
        Some(batches) => batches[0].offset,
        None => -1,
    }
}

/// Reads the next batches of `reader` as Go's `ReadNextNotifications` does,
/// and decodes them as the clients get them, as Go's `readNotifications`, or
/// returns `None` where that read waits, rather than wait.
pub(crate) async fn read_notifications(
    db: &Db<SimFs>,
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
pub(crate) fn offsets(batches: &[NotificationBatch]) -> Vec<i64> {
    batches.iter().map(|batch| batch.offset).collect()
}

/// Applies at `offset` a put of the key `k<offset>`, as Go's
/// `writeNotification`.
pub(crate) async fn write_notification(db: &Db<SimFs>, offset: i64) {
    let request = puts(vec![put(format!("k{offset}"), "v")]);
    write(db, &request, offset).await.unwrap();
}

/// The keys of the notifications of `batch`, as text.
pub(crate) fn notification_keys(batch: &NotificationBatch) -> Vec<String> {
    batch
        .notifications
        .iter()
        .map(|entry| text(entry.key.as_deref().unwrap_or_default()))
        .collect()
}

/// The notification of `key` in `batch`.
pub(super) fn find_notification<'a>(
    batch: &'a NotificationBatch,
    key: &str,
) -> Option<&'a Notification> {
    let entry = batch
        .notifications
        .iter()
        .find(|entry| entry.key.as_deref() == Some(key.as_bytes()))?;
    Some(&entry.value)
}

/// A callback that runs the hooks of a test, and otherwise does nothing, as
/// the no-op callback.
pub(crate) struct FakeCallback {
    pub(super) validate_put: fn(&PutRequestView<'_>, Features) -> Status,
    pub(super) on_put: fn(&[u8]) -> Result<Status, DbError>,
    pub(super) on_delete: fn(&[u8]) -> Result<(), DbError>,
    /// How many deletions it ran on.
    pub(super) deletes: usize,
}

impl Default for FakeCallback {
    fn default() -> Self {
        FakeCallback {
            validate_put: |_, _| Status::OK,
            on_put: |_| Ok(Status::OK),
            on_delete: |_| Ok(()),
            deletes: 0,
        }
    }
}

/// The key that Go's `FailureCallback` fails the writes of.
pub(crate) const FAILURE_KEY: &str = "failure";

impl FakeCallback {
    /// The callback of Go's `FailureCallback`: it fails the puts with a
    /// secondary index whose name has a "/", once the feature that validates
    /// the names is enabled, and the puts and the deletions of
    /// [`FAILURE_KEY`].
    pub(crate) fn failure() -> Self {
        FakeCallback {
            validate_put: |put, features| {
                let invalid = put
                    .secondary_indexes
                    .iter()
                    .any(|index| index.index_name.contains(&b'/'));
                if invalid && features.contains(Feature::FEATURE_SECONDARY_INDEX_NAME_VALIDATION) {
                    Status::INVALID_ARGUMENT
                } else {
                    Status::OK
                }
            },
            on_put: |key| match key == FAILURE_KEY.as_bytes() {
                true => Err(injected_failure(key)),
                false => Ok(Status::OK),
            },
            on_delete: |key| match key == FAILURE_KEY.as_bytes() {
                true => Err(injected_failure(key)),
                false => Ok(()),
            },
            ..Default::default()
        }
    }
}

impl UpdateCallback for FakeCallback {
    fn validate_put(&self, put: &PutRequestView<'_>, features: Features) -> Status {
        (self.validate_put)(put, features)
    }

    async fn on_put<F: Fs>(
        &mut self,
        _: &mut WriteBatch<'_, F>,
        _: &mut Notifications,
        key: &[u8],
        _: &PutRequestView<'_>,
        _: Option<&StorageEntryView<'_>>,
        _: Features,
    ) -> Result<Status, DbError> {
        (self.on_put)(key)
    }

    async fn on_delete<F: Fs>(
        &mut self,
        _: &mut WriteBatch<'_, F>,
        _: &mut Notifications,
        key: &[u8],
        _: &StorageEntryView<'_>,
        _: Features,
    ) -> Result<(), DbError> {
        self.deletes += 1;
        (self.on_delete)(key)
    }
}

/// The text that a subscriber of the tests logs: each writer that it makes
/// appends to it.
#[derive(Clone, Default)]
pub(crate) struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    pub(crate) fn text(&self) -> String {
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
pub(crate) struct WakeCounter(AtomicUsize);

impl WakeCounter {
    pub(crate) fn count(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

impl Wake for WakeCounter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// The error that the fake callback injects: a record that it reads, at
/// `key`, is damaged, as the callbacks of the leader find one.
pub(super) fn injected_failure(key: &[u8]) -> DbError {
    let source = StorageEntryView::decode_view(&[0xff]).unwrap_err();
    DbError::CorruptedRecord {
        key: key.to_vec(),
        source,
    }
}

/// A key, or a value, as text: its ASCII, and its other bytes escaped.
pub(crate) fn text(bytes: &[u8]) -> String {
    bytes.escape_ascii().to_string()
}

pub(super) struct Lcg(pub(super) u64);

impl Lcg {
    pub(super) fn below(&mut self, bound: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % bound
    }
}

/// Runs `test` once, through [`dst::run`], on stores that keep a log of their
/// writes if `use_wal`, and returns what it computes: for a test that compares
/// the results of several runs.
pub(crate) fn compute<T: 'static>(
    use_wal: bool,
    test: impl AsyncFnOnce(Stores) -> T + 'static,
) -> T {
    dst::run(|runtime| async move { test(Stores::new(runtime, use_wal)).await })
}

/// The key of the session `id`.
pub(crate) fn session_of(id: i64) -> Vec<u8> {
    let mut key = b"__oxia/session/".to_vec();
    if id < 0 {
        key.extend_from_slice(format!("-{:015x}", id.unsigned_abs()).as_bytes());
    } else {
        key.extend_from_slice(format!("{id:016x}").as_bytes());
    }
    key
}

/// The shadow key of the ephemeral record at `key`, of the session `id`.
pub(crate) fn shadow_of(id: i64, key: &[u8]) -> Vec<u8> {
    let mut shadow = session_of(id);
    shadow.push(b'/');
    path_escape(key, &mut shadow);
    shadow
}

/// The key of the entry that the index `name`, with the secondary key
/// `secondary_key`, gives the record at `key`.
pub(crate) fn index_key_of(key: &[u8], name: &str, secondary_key: &str) -> Vec<u8> {
    let mut entry = format!("__oxia/idx/{name}/{secondary_key}\x01").into_bytes();
    path_escape(key, &mut entry);
    entry
}

/// Ephemeral keys whose escaped form starts with a byte below '/', and above
/// it. With the natural key sorting, the legacy range of the shadow keys of a
/// session only holds the shadow keys of the former.
pub(crate) const EPHEMERAL_KEYS_BELOW_SLASH: [&str; 6] =
    ["!bang", "$dollar", "-dash", ".dot", "/x/y", "é"];

pub(crate) const EPHEMERAL_KEYS_ABOVE_SLASH: [&str; 8] =
    ["0eph", "9", ":colon", "@at", "A", "_under", "a", "~tilde"];
