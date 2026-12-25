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

use std::path::Path;
use std::pin::pin;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use buffa::{Message, MessageView};
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, GetRequestView, GetResponse, KeyComparisonType, WriteResponse,
};
use oxia_proto::replication::{Ack, Append, LogEntry, LogEntryView, SnapshotChunk};
use oxia_rt::JoinHandle;
use roble::{Access, Disk, ReadBuf};

use std::rc::Rc;

use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::HashRange;
use oxia_proto::replication::SnapshotResponse;
use oxia_rt::Runtime;
use roble::Fs;

use crate::controller::shard_director::Shared;
use crate::controller::term::{FencedHead, ShardStatus, SplitRange, TermConfig};
use crate::error::ShardError;
use crate::rpc::rpc_provider::tests::FakeReplicationRpc;
use crate::shard::{Shard, ShardHandle};
use crate::sm::apply_log_entry;
use crate::sm::tests::write_entry;
use crate::wal::tests::{
    TempDir as WalDir, append_all, open_watched, wal_buffer, wal_options_with,
};
use crate::wal::{INVALID_OFFSET, LogStart, WalOptions};
use fanwal::Buffer;
use oxia_async::CancellationToken;
use oxia_db::NoOpCallback;
use oxia_db::kvstore::tests::{DirFs, FaultFs, TempDir};
use oxia_db::kvstore::{Factory, FactoryOptions, GetBuf, StoreEnv};
use oxia_db::tests::CapturedLogs;
pub(super) use oxia_db::tests::logged_test;
use oxia_db::tests::{put, puts};
use oxia_db::{Db, INVALID_TERM, TermOptions};
use oxia_dsapi::stream::{LocalClient, Replies, Requests};

pub(super) const NAMESPACE: &str = "default";
pub(super) const SHARD: i64 = 0;

pub(super) type Fc<F = DirFs> = ShardHandle<F, FakeReplicationRpc>;

/// The messages that wait for either end of a call: those of a test that reads the acks
/// once it has sent every entry.
pub(super) const AHEAD: usize = 256;

pub(super) struct Env<F: Fs = DirFs> {
    pub(super) kv: Rc<Factory<F>>,
    pub(super) leader_kv: Factory<F>,
    pub(super) wal: WalOptions,
    pub(super) wal_buffer: Buffer,
    /// The directory of the logs, on the disk: fanwal writes no other.
    pub(super) wal_dir: Rc<WalDir>,
    pub(super) runtime: Runtime,
    pub(super) fs: F,
}

impl<F: Fs + 'static> Env<F> {
    pub(super) fn new(fs: F, runtime: Runtime, base_dir: &Path) -> Self {
        let kv_options = |data_dir: &str| FactoryOptions {
            data_dir: base_dir.join(data_dir),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        };
        let kv = Rc::new(Factory::new(
            StoreEnv::new(fs.clone(), runtime.clone()),
            kv_options("data"),
        ));
        let leader_kv = Factory::new(
            StoreEnv::new(fs.clone(), runtime.clone()),
            kv_options("leader"),
        );
        let wal_dir = Rc::new(WalDir::new("follower"));
        Env {
            kv,
            leader_kv,
            wal: wal_options_with(&wal_dir.0, 128 * 1024),
            wal_buffer: wal_buffer(),
            wal_dir,
            runtime,
            fs,
        }
    }

    pub(super) async fn open(&self) -> Rc<Fc<F>> {
        self.open_in(NAMESPACE).await
    }

    pub(super) async fn open_in(&self, namespace: &str) -> Rc<Fc<F>> {
        let fc = self.shard();
        fc.open(namespace, None).await.unwrap();
        fc
    }

    /// The shard, which no call opened yet.
    pub(super) fn shard(&self) -> Rc<Fc<F>> {
        shard(&self.runtime, &self.kv, &self.wal, &self.wal_buffer)
    }

    pub(super) async fn open_db(&self) -> Db<F> {
        Db::open(&self.kv, NAMESPACE, SHARD, Some(Encoder::Hierarchical))
            .await
            .unwrap()
    }

    pub(super) async fn write_db(&self, term: i64, offsets: std::ops::Range<i64>) {
        let db = self.open_db().await;
        for offset in offsets {
            apply(&db, &entry(term, offset)).await;
        }
        db.update_term(term, &TermOptions::default(), 0)
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    pub(super) async fn replicating_follower(&self) -> Rc<Fc<F>> {
        let fc = self.open().await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, INVALID_OFFSET).await.unwrap();
        fc
    }

    pub(super) async fn append_uncommitted_entries(&self, fc: &Rc<Fc<F>>, count: i64) {
        let stream = self.append_entries(fc, 1);
        for offset in 0..count {
            stream
                .add_request(add_request(
                    1,
                    offset,
                    &[("a", &offset.to_string())],
                    INVALID_OFFSET,
                ))
                .await;
        }
        for offset in 0..count {
            assert_eq!(stream.get_response().await, offset);
        }
        assert!(matches!(
            stream.cancel().await,
            Err(ShardError::StreamEnded)
        ));
    }

    /// Writes the entries of `offsets` in the log, before the database holds any.
    pub(super) async fn write_log(&self, term: i64, offsets: std::ops::Range<i64>) {
        let start = LogStart::after(INVALID_OFFSET);
        let opened = open_watched(&self.wal, NAMESPACE, SHARD, start).await;
        let (wal, _, _) = opened.unwrap();
        append_all(&wal, offsets.map(|offset| entry(term, offset))).await;
        wal.close().await.unwrap();
    }

    pub(super) async fn follower_with_records(&self) -> Rc<Fc<F>> {
        self.write_log(1, 0..2).await;
        self.write_db(1, 0..2).await;
        self.open().await
    }

    pub(super) fn append_entries(&self, fc: &Rc<Fc<F>>, term: i64) -> ReplicateStream {
        self.append_entries_of(fc, term, None)
    }

    /// Opens the stream of a leader of `term`, which `split` observes.
    pub(super) fn append_entries_of(
        &self,
        fc: &Rc<Fc<F>>,
        term: i64,
        split: Option<SplitRange>,
    ) -> ReplicateStream {
        let (caller, requests, replies) = LocalClient::open(AHEAD);
        let fc = Rc::clone(fc);
        let handler = self.runtime.spawn(async move {
            let ended = fc.append_entries(NAMESPACE, term, split, requests, replies);
            ended.await
        });
        ReplicateStream { caller, handler }
    }

    pub(super) async fn install_snapshot(
        &self,
        fc: &Rc<Fc<F>>,
        chunks: &[SnapshotChunk],
    ) -> Result<(), ShardError> {
        self.install_snapshot_of(fc, None, chunks).await
    }

    /// Installs the snapshot of a leader, which `split` observes.
    pub(super) async fn install_snapshot_of(
        &self,
        fc: &Rc<Fc<F>>,
        split: Option<SplitRange>,
        chunks: &[SnapshotChunk],
    ) -> Result<(), ShardError> {
        let (caller, (requests, replies), sender) = self.send_snapshot(chunks);
        let handler = {
            let fc = Rc::clone(fc);
            self.runtime
                .spawn(async move { install(&fc, split, requests, replies).await })
        };
        let result = handler.await;
        drop(sender);
        while let Some(message) = caller.next().await {
            let response = SnapshotResponse::decode_from_slice(&message).unwrap();
            assert_eq!(response.ack_offset, fc.applied_offset());
        }
        result
    }

    /// The stream on which a leader sends `chunks`, and the task that sends
    /// them.
    pub(super) fn send_snapshot(
        &self,
        chunks: &[SnapshotChunk],
    ) -> (Rc<LocalClient>, (Requests, Replies), JoinHandle<()>) {
        let (caller, requests, replies) = LocalClient::open(AHEAD);
        let caller = Rc::new(caller);
        let sender = {
            let caller = Rc::clone(&caller);
            let chunks = chunks.to_vec();
            self.runtime.spawn(async move {
                for chunk in chunks {
                    caller.send(chunk.encode_to_vec()).await;
                }
                caller.finish().await;
            })
        };
        (caller, (requests, replies), sender)
    }

    pub(super) async fn snapshot_chunks(&self, term: i64) -> Vec<SnapshotChunk> {
        self.snapshot_chunks_up_to(term, 99).await
    }

    pub(super) async fn snapshot_chunks_up_to(&self, term: i64, last: i64) -> Vec<SnapshotChunk> {
        let db = Db::open(
            &self.leader_kv,
            NAMESPACE,
            SHARD,
            Some(Encoder::Hierarchical),
        )
        .await
        .unwrap();
        for i in 0..=last {
            let entry = write_entry(i, puts(vec![put(format!("key-{i}"), format!("value-{i}"))]));
            apply(&db, &entry).await;
        }
        db.update_term(term, &TermOptions::default(), 0)
            .await
            .unwrap();
        db.close().await.unwrap();
        self.leader_chunks(term).await
    }

    pub(super) async fn leader_chunks(&self, term: i64) -> Vec<SnapshotChunk> {
        let dir = self.leader_kv.database_dir(NAMESPACE, SHARD);
        let mut chunks = Vec::new();
        for entry in self.fs.list(&dir).await.unwrap() {
            if entry.name == Path::new("LOCK") {
                continue;
            }
            let disk = self
                .fs
                .open(&dir.join(&entry.name), Access::ReadOnly)
                .await
                .unwrap();
            let len = disk.len().await.unwrap();
            let (read, buf) = disk
                .read(ReadBuf::with_len(len as usize), 0, Default::default())
                .await;
            read.unwrap();
            disk.close().await.unwrap();
            chunks.push(SnapshotChunk {
                term,
                name: entry.name.to_string_lossy().into_owned().into(),
                content: buf.into_vec(),
                chunk_index: 0,
                chunk_count: 1,
                ..SnapshotChunk::default()
            });
        }
        chunks
    }

    pub(super) async fn install_split_test_snapshot(
        &self,
        fc: &Rc<Fc<F>>,
        split: Option<SplitRange>,
        term: i64,
        options: &TermOptions,
    ) {
        let chunks = self.split_test_snapshot_chunks(term, options).await;
        let installed = self.install_snapshot_of(fc, split, &chunks).await;
        installed.unwrap();
    }

    pub(super) async fn split_test_snapshot_chunks(
        &self,
        term: i64,
        options: &TermOptions,
    ) -> Vec<SnapshotChunk> {
        let db = Db::open(
            &self.leader_kv,
            NAMESPACE,
            SHARD,
            Some(Encoder::Hierarchical),
        )
        .await
        .unwrap();
        for (offset, key) in SPLIT_TEST_KEYS.iter().enumerate() {
            let value = format!("snapshot-{key}");
            apply(
                &db,
                &write_entry(offset as i64, puts(vec![put(key, value)])),
            )
            .await;
        }
        db.update_term(term, options, 0).await.unwrap();
        db.close().await.unwrap();
        self.leader_chunks(term).await
    }

    pub(super) async fn eventually(&self, condition: impl Fn() -> bool) {
        for _ in 0..1000 {
            if condition() {
                return;
            }
            self.runtime.sleep(Duration::from_millis(10)).await;
        }
        panic!("the condition never held");
    }
}

pub(super) struct ReplicateStream {
    pub(super) caller: LocalClient,
    pub(super) handler: JoinHandle<Result<(), ShardError>>,
}

impl ReplicateStream {
    pub(super) async fn add_request(&self, append: Append) {
        self.caller.send(append.encode_to_vec()).await;
    }

    pub(super) async fn get_response(&self) -> i64 {
        let message = self.caller.next().await.expect("an ack");
        Ack::decode_from_slice(&message).unwrap().offset
    }

    pub(super) async fn join(self) -> Result<(), ShardError> {
        self.handler.await
    }

    pub(super) async fn end(self) -> Result<(), ShardError> {
        self.caller.finish().await;
        self.handler.await
    }

    pub(super) async fn cancel(self) -> Result<(), ShardError> {
        drop(self.caller);
        self.handler.await
    }
}

/// Runs `test` on compio, with an environment on [`DirFs`].
pub(super) fn simulate(test: impl AsyncFn(Env) + Clone + Sync + 'static) {
    logged_test(move |runtime| {
        let test = test.clone();
        async move { test(Env::sim(runtime)).await }
    });
}

pub(super) fn on_disk<T>(name: &str, test: impl AsyncFnOnce(Env<FaultFs>) -> T) -> T {
    let dir = TempDir::new(name);
    run_on(FaultFs::default(), &dir.0, test)
}

/// Runs `test` on a runtime of its own, with an environment in `base_dir` of
/// `fs`, as one life of the process.
pub(super) fn run_on<F: Fs + 'static, T>(
    fs: F,
    base_dir: &Path,
    test: impl AsyncFnOnce(Env<F>) -> T,
) -> T {
    oxia_db::tests::logged(|| {
        Runtime::block_on_compio(async |runtime| test(Env::new(fs, runtime, base_dir)).await)
            .unwrap()
    })
}

pub(super) fn entry(term: i64, offset: i64) -> LogEntry {
    let mut entry = write_entry(offset, puts(vec![put("a", offset.to_string())]));
    entry.term = term;
    entry
}

pub(super) fn add_request(
    term: i64,
    offset: i64,
    kvs: &[(&str, &str)],
    commit_offset: i64,
) -> Append {
    let request = puts(kvs.iter().map(|(k, v)| put(k, v)).collect());
    let mut entry = write_entry(offset, request);
    entry.term = term;
    Append {
        term,
        entry: entry.into(),
        commit_offset,
        ..Append::default()
    }
}

pub(super) fn advertisement(commit_offset: i64) -> Append {
    Append {
        term: 1,
        commit_offset,
        ..Append::default()
    }
}

pub(super) async fn append<F: Fs + 'static>(fc: &Fc<F>, term: i64, offsets: std::ops::Range<i64>) {
    append_all(&fc.wal(), offsets.map(|offset| entry(term, offset))).await;
}

pub(super) async fn apply<F: Fs>(db: &Db<F>, entry: &LogEntry) {
    let bytes = entry.encode_to_vec();
    let view = LogEntryView::decode_view(&bytes).unwrap();
    apply_log_entry(db, &view, &mut NoOpCallback, &mut WriteResponse::default())
        .await
        .unwrap();
}

pub(super) async fn new_term<F: Fs + 'static>(
    fc: &Fc<F>,
    term: i64,
) -> Result<FencedHead, ShardError> {
    fc.new_term(NAMESPACE, term, None).await
}

pub(super) async fn new_term_with<F: Fs + 'static>(
    fc: &Fc<F>,
    term: i64,
    config: &TermConfig,
) -> Result<FencedHead, ShardError> {
    fc.new_term(NAMESPACE, term, Some(config)).await
}

pub(super) async fn truncate<F: Fs + 'static>(
    fc: &Fc<F>,
    term: i64,
    head_offset: i64,
) -> Result<i64, ShardError> {
    fc.truncate(NAMESPACE, term, head_offset).await
}

pub(super) fn get_status<F: Fs + 'static>(fc: &Fc<F>) -> Result<ShardStatus, ShardError> {
    // Nothing changes the shard, and it doesn't lead: there is nothing to wait for
    poll_now(fc.get_status()).expect("the shard changes")
}

/// What `future` returns, if it doesn't wait for anything.
pub(super) fn poll_now<T>(future: impl Future<Output = T>) -> Option<T> {
    let mut cx = Context::from_waker(Waker::noop());
    match pin!(future).poll(&mut cx) {
        Poll::Ready(value) => Some(value),
        Poll::Pending => None,
    }
}

/// Whether a stream of the leader is open.
pub(super) fn is_streaming<F: Fs + 'static>(fc: &Fc<F>) -> bool {
    let streaming = fc.peek(|shard| matches!(shard, Shard::Follower(f) if f.is_streaming()));
    streaming.unwrap_or(false)
}

/// Installs the snapshot of `requests`, of a leader that doesn't say its term.
pub(super) async fn install<F: Fs + 'static>(
    fc: &Fc<F>,
    split: Option<SplitRange>,
    requests: Requests,
    replies: Replies,
) -> Result<(), ShardError> {
    let installed = fc.install_snapshot(NAMESPACE, INVALID_TERM, split, requests, replies);
    installed.await
}

pub(super) async fn delete<F: Fs + 'static>(fc: &Fc<F>, term: i64) -> Result<(), ShardError> {
    fc.delete(NAMESPACE, term).await
}

pub(super) fn head(response: &FencedHead) -> (i64, i64) {
    (response.head_entry_id.term, response.head_entry_id.offset)
}

pub(super) async fn read_value<F: Fs + 'static>(fc: &Fc<F>, key: &str) -> Option<String> {
    let request = GetRequest {
        key: key.into(),
        include_value: true,
        comparison_type: KeyComparisonType::EQUAL.into(),
        ..GetRequest::default()
    };
    let bytes = request.encode_to_vec();
    let view = GetRequestView::decode_view(&bytes).unwrap();
    let mut response = GetResponse::default();
    let db = fc.db().unwrap();
    db.get(&view, &mut GetBuf::new(), &mut response)
        .await
        .unwrap();
    response
        .value
        .map(|value| String::from_utf8(value).unwrap())
}

pub(super) fn natural() -> TermConfig {
    TermConfig {
        key_sorting: Some(Encoder::Natural),
        ..TermConfig::default()
    }
}

pub(super) fn capture_logs() -> CapturedLogs {
    CapturedLogs::new(tracing::Level::DEBUG)
}

pub(super) const SPLIT_TEST_KEYS: [&str; 6] = ["a", "b", "c", "d", "e", "f"];

pub(super) fn split_test_hash_range() -> HashRange {
    HashRange {
        min: 0,
        max: 0x7fff_ffff,
        ..HashRange::default()
    }
}

pub(super) async fn assert_split_test_keys<F: Fs + 'static>(fc: &Fc<F>, expected: &[(&str, &str)]) {
    for key in SPLIT_TEST_KEYS {
        let value = expected.iter().find(|(k, _)| *k == key).map(|(_, v)| *v);
        assert_eq!(read_value(fc, key).await.as_deref(), value, "{key}");
    }
}

impl Env<DirFs> {
    pub(super) fn sim(runtime: Runtime) -> Self {
        Env::new(DirFs::default(), runtime, Path::new(""))
    }

    pub(super) fn crash(&self, fc: Rc<Fc>) -> Crashed {
        self.fs.crash();
        std::mem::forget(fc);
        Crashed {
            kv: Rc::new(Factory::new(
                StoreEnv::new(self.fs.clone(), self.runtime.clone()),
                FactoryOptions {
                    data_dir: "data".into(),
                    cache_size_mb: 1,
                    use_wal: false,
                    sync_data: false,
                },
            )),
            wal: wal_options_with(&self.wal_dir.0, 128 * 1024),
            wal_buffer: wal_buffer(),
            _wal_dir: Rc::clone(&self.wal_dir),
            runtime: self.runtime.clone(),
        }
    }
}

pub(super) struct Crashed {
    pub(super) kv: Rc<Factory<DirFs>>,
    pub(super) wal: WalOptions,
    pub(super) wal_buffer: Buffer,
    pub(super) _wal_dir: Rc<WalDir>,
    pub(super) runtime: Runtime,
}

impl Crashed {
    pub(super) async fn open(&self) -> Rc<Fc> {
        let fc = self.shard();
        fc.open(NAMESPACE, None).await.unwrap();
        fc
    }

    pub(super) fn shard(&self) -> Rc<Fc> {
        shard(&self.runtime, &self.kv, &self.wal, &self.wal_buffer)
    }
}

/// The shard on what is on disk, which no call opened yet.
fn shard<F: Fs + 'static>(
    runtime: &Runtime,
    kv: &Rc<Factory<F>>,
    wal: &WalOptions,
    wal_buffer: &Buffer,
) -> Rc<Fc<F>> {
    let shared = Shared::new(
        runtime.clone(),
        Rc::clone(kv),
        wal.clone(),
        wal_buffer.clone(),
        Rc::default(),
    );
    let ctx = CancellationToken::new();
    Rc::new(ShardHandle::new(Rc::new(shared), SHARD, ctx))
}

/// The range that the split child keeps of the parent's.
pub(super) fn split_test_range() -> Option<SplitRange> {
    Some(SplitRange {
        hash_range: split_test_hash_range(),
        parent_hash_range: None,
    })
}
