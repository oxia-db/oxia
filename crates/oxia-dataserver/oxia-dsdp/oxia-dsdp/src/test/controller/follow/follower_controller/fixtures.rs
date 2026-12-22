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
use std::time::Duration;

use buffa::{Message, MessageView};
use bytes::Bytes;
use http::HeaderMap;
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, GetRequestView, GetResponse, KeyComparisonType, WriteResponse,
};
use oxia_proto::replication::{
    Ack, Append, LogEntry, LogEntryView, SnapshotChunk, TruncateRequest,
};
use oxia_rt::JoinHandle;
use roble::sim::SimFs;
use roble::{Access, Disk, ReadBuf};

use std::rc::Rc;

use oxia_error::{Code, Status};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::HashRange;
use oxia_proto::replication::{EntryId, SnapshotResponse, TruncateRequestView, TruncateResponse};
use oxia_rt::Runtime;
use roble::Fs;

use super::super::error::FollowerError;
use super::super::follower_controller::FollowerController;
use crate::controller::lead::leader_controller::tests::{trimming_wal_factory, wal_factory};
use crate::controller::statemachine::apply_log_entry;
use crate::controller::statemachine::tests::write_entry;
use crate::controller::term::{FencedHead, ShardStatus, TermConfig};
use oxia_db::NoOpCallback;
use oxia_db::kvstore::tests::{FaultFs, TempDir};
use oxia_db::kvstore::{Factory, FactoryOptions, GetBuf, StoreEnv};
use oxia_db::tests::CapturedLogs;
pub(super) use oxia_db::tests::logged_test;
use oxia_db::tests::{put, puts};
use oxia_db::{Db, TermOptions};
use oxia_stream::inbox::{Inbox, inbox};
use oxia_stream::method::{Port, find};
use oxia_stream::stream::ShardEnd;
use oxia_stream::stream::{CallerEnd, CoreId, Letter, Open, Streams, ToCaller, credit_of};
use oxia_wal::{self as wal, INVALID_OFFSET};

pub(super) const NAMESPACE: &str = "default";
pub(super) const SHARD: i64 = 0;
pub(super) const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
pub(super) const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";

pub(super) struct Env<F: Fs = SimFs> {
    pub(super) kv: Rc<Factory<F>>,
    pub(super) leader_kv: Factory<F>,
    pub(super) wal: wal::Factory,
    pub(super) runtime: Runtime,
    pub(super) fs: F,
    pub(super) wal_dir: Rc<tempfile::TempDir>,
    pub(super) streams: Rc<Streams>,
    pub(super) _inbox: Inbox<Letter>,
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
        let wal_dir = Rc::new(tempfile::tempdir().unwrap());
        let wal = wal_factory(&runtime, wal_dir.path());
        let (sender, inbox) = inbox();
        let streams = Streams::new(CoreId(0), vec![sender]);
        Env {
            kv,
            leader_kv,
            wal,
            runtime,
            fs,
            streams,
            wal_dir,
            _inbox: inbox,
        }
    }

    pub(super) async fn open(&self) -> Rc<FollowerController<F>> {
        self.open_in(NAMESPACE).await
    }

    pub(super) async fn open_in(&self, namespace: &str) -> Rc<FollowerController<F>> {
        FollowerController::new(
            Rc::clone(&self.kv),
            &self.wal,
            self.runtime.clone(),
            namespace,
            SHARD,
            None,
        )
        .await
        .unwrap()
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

    pub(super) async fn replicating_follower(&self) -> Rc<FollowerController<F>> {
        let fc = self.open().await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, 1, INVALID_OFFSET).await.unwrap();
        fc
    }

    pub(super) async fn append_uncommitted_entries(
        &self,
        fc: &Rc<FollowerController<SimFs>>,
        count: i64,
    ) {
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
            Err(FollowerError::Canceled)
        ));
    }

    pub(super) async fn follower_with_records(&self) -> Rc<FollowerController<F>> {
        self.write_db(1, 0..2).await;
        let fc = self.open().await;
        append(&fc, 1, 0..2).await;
        fc
    }

    pub(super) fn open_stream(&self, path: &str, term: i64) -> (CallerEnd, ShardEnd) {
        let head = Open {
            method: find(Port::Internal, path).unwrap(),
            shard: SHARD,
            term: Some(term),
            metadata: HeaderMap::new(),
            deadline: None,
        };
        self.streams.open_here(head, None)
    }

    pub(super) fn append_entries(
        &self,
        fc: &Rc<FollowerController<SimFs>>,
        term: i64,
    ) -> ReplicateStream {
        let (caller, end) = self.open_stream(REPLICATE, term);
        let fc = Rc::clone(fc);
        let handler = self
            .runtime
            .spawn(async move { fc.append_entries(end, term).await });
        ReplicateStream { caller, handler }
    }

    pub(super) async fn install_snapshot(
        &self,
        fc: &Rc<FollowerController<SimFs>>,
        chunks: &[SnapshotChunk],
    ) -> Result<(), FollowerError> {
        let (result, status) = self.install_snapshot_with_status(fc, chunks).await;
        if result.is_ok() {
            assert_eq!(status.code(), Code::Ok);
        }
        result
    }

    pub(super) async fn install_snapshot_with_status(
        &self,
        fc: &Rc<FollowerController<SimFs>>,
        chunks: &[SnapshotChunk],
    ) -> (Result<(), FollowerError>, Status) {
        let (caller, end) = self.open_stream(SEND_SNAPSHOT, 1);
        let handler = {
            let fc = Rc::clone(fc);
            self.runtime
                .spawn(async move { fc.install_snapshot(end).await })
        };
        let caller = Rc::new(caller);
        let sender = {
            let caller = Rc::clone(&caller);
            let chunks = chunks.to_vec();
            self.runtime.spawn(async move {
                for chunk in chunks {
                    caller.credit().await;
                    caller.send(Bytes::from(chunk.encode_to_vec()));
                }
                caller.half_close();
            })
        };
        let result = handler.await;
        drop(sender);
        loop {
            match caller.next().await {
                ToCaller::Message(message) => {
                    let response = SnapshotResponse::decode_from_slice(&message).unwrap();
                    assert_eq!(response.ack_offset, fc.commit_offset());
                }
                ToCaller::Close(status) => return (result, status),
                ToCaller::NotHere(_) => unreachable!("one core"),
            }
        }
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
        fc: &Rc<FollowerController<SimFs>>,
        term: i64,
        options: &TermOptions,
    ) {
        let chunks = self.split_test_snapshot_chunks(term, options).await;
        self.install_snapshot(fc, &chunks).await.unwrap();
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
    pub(super) caller: CallerEnd,
    pub(super) handler: JoinHandle<Result<(), FollowerError>>,
}

impl ReplicateStream {
    pub(super) async fn add_request(&self, append: Append) {
        self.caller.credit().await;
        self.caller.send(Bytes::from(append.encode_to_vec()));
    }

    pub(super) async fn get_response(&self) -> i64 {
        match self.caller.next().await {
            ToCaller::Message(message) => {
                self.caller.grant(credit_of(&message));
                Ack::decode_from_slice(&message).unwrap().offset
            }
            other => panic!("no ack: {other:?}"),
        }
    }

    pub(super) async fn join(self) -> Result<(), FollowerError> {
        self.handler.await
    }

    pub(super) async fn end(self) -> Result<(), FollowerError> {
        self.end_with_status().await.0
    }

    pub(super) async fn end_with_status(self) -> (Result<(), FollowerError>, Status) {
        self.caller.half_close();
        let result = self.handler.await;
        loop {
            if let ToCaller::Close(status) = self.caller.next().await {
                return (result, status);
            }
        }
    }

    pub(super) async fn cancel(self) -> Result<(), FollowerError> {
        drop(self.caller);
        self.handler.await
    }
}

/// Runs `test` on compio, with an environment on [`SimFs`].
pub(super) fn simulate(test: impl AsyncFn(Env) + Clone + Sync + 'static) {
    logged_test(move |runtime| {
        let test = test.clone();
        async move { test(Env::sim(runtime)).await }
    });
}

pub(super) fn on_disk<T>(name: &str, test: impl AsyncFnOnce(Env<FaultFs>) -> T) -> T {
    let dir = TempDir::new(name);
    oxia_db::tests::logged(|| {
        Runtime::block_on_compio(async |runtime| {
            test(Env::new(FaultFs::default(), runtime, &dir.0)).await
        })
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

pub(super) async fn append<F: Fs + 'static>(
    fc: &FollowerController<F>,
    term: i64,
    offsets: std::ops::Range<i64>,
) {
    for offset in offsets {
        fc.wal
            .append_async(&entry(term, offset), None)
            .await
            .unwrap();
    }
    fc.wal.sync().await.unwrap();
}

pub(super) async fn apply<F: Fs>(db: &Db<F>, entry: &LogEntry) {
    let bytes = entry.encode_to_vec();
    let view = LogEntryView::decode_view(&bytes).unwrap();
    apply_log_entry(db, &view, &mut NoOpCallback, &mut WriteResponse::default())
        .await
        .unwrap();
}

pub(super) async fn new_term<F: Fs + 'static>(
    fc: &FollowerController<F>,
    term: i64,
) -> Result<FencedHead, FollowerError> {
    fc.new_term(term, None).await
}

pub(super) async fn new_term_with<F: Fs + 'static>(
    fc: &FollowerController<F>,
    term: i64,
    config: &TermConfig,
) -> Result<FencedHead, FollowerError> {
    fc.new_term(term, Some(config)).await
}

pub(super) async fn truncate<F: Fs + 'static>(
    fc: &FollowerController<F>,
    term: i64,
    head_term: i64,
    head_offset: i64,
) -> Result<TruncateResponse, FollowerError> {
    let request = TruncateRequest {
        shard: SHARD,
        term,
        head_entry_id: EntryId {
            term: head_term,
            offset: head_offset,
            ..EntryId::default()
        }
        .into(),
        ..TruncateRequest::default()
    };
    let bytes = request.encode_to_vec();
    fc.truncate(&TruncateRequestView::decode_view(&bytes).unwrap())
        .await
}

pub(super) fn get_status<F: Fs + 'static>(
    fc: &FollowerController<F>,
) -> Result<ShardStatus, FollowerError> {
    fc.get_status()
}

pub(super) async fn delete<F: Fs + 'static>(
    fc: &FollowerController<F>,
    term: i64,
) -> Result<(), FollowerError> {
    fc.delete(term).await
}

pub(super) fn head(response: &FencedHead) -> (i64, i64) {
    (response.head_entry_id.term, response.head_entry_id.offset)
}

pub(super) async fn read_value<F: Fs + 'static>(
    fc: &FollowerController<F>,
    key: &str,
) -> Option<String> {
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

pub(super) async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            return std::task::Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    })
    .await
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

pub(super) async fn assert_split_test_keys<F: Fs + 'static>(
    fc: &FollowerController<F>,
    expected: &[(&str, &str)],
) {
    for key in SPLIT_TEST_KEYS {
        let value = expected.iter().find(|(k, _)| *k == key).map(|(_, v)| *v);
        assert_eq!(read_value(fc, key).await.as_deref(), value, "{key}");
    }
}

impl Env<SimFs> {
    pub(super) fn sim(runtime: Runtime) -> Self {
        Env::new(SimFs::new(), runtime, Path::new(""))
    }

    pub(super) fn crash(&self, fc: Rc<FollowerController<SimFs>>) -> Crashed {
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
            wal: wal_factory(&self.runtime, self.wal_dir.path()),
            runtime: self.runtime.clone(),
        }
    }
}

pub(super) struct Crashed {
    pub(super) kv: Rc<Factory<SimFs>>,
    pub(super) wal: wal::Factory,
    pub(super) runtime: Runtime,
}

impl Crashed {
    pub(super) async fn open(&self) -> Rc<FollowerController<SimFs>> {
        FollowerController::new(
            Rc::clone(&self.kv),
            &self.wal,
            self.runtime.clone(),
            NAMESPACE,
            SHARD,
            None,
        )
        .await
        .unwrap()
    }
}

impl<F: Fs + 'static> FollowerController<F> {
    pub(crate) fn split_hash_ranges(&self) -> (Option<HashRange>, Option<HashRange>) {
        (
            self.split_hash_range.borrow().clone(),
            self.split_parent_hash_range.borrow().clone(),
        )
    }
}

pub(super) fn reads_of(logs: &[String], offset: i64) -> usize {
    let field = format!(" offset={offset}");
    logs.iter()
        .filter(|line| line.contains("Reading entry") && line.ends_with(&field))
        .count()
}

impl<F: Fs + 'static> Env<F> {
    pub(super) fn set_wal_read_only(&self, read_only: bool) {
        use std::os::unix::fs::PermissionsExt;
        let mode = if read_only { 0o555 } else { 0o755 };
        let namespace = self.wal_dir.path().join(NAMESPACE);
        std::fs::set_permissions(namespace, std::fs::Permissions::from_mode(mode)).unwrap();
    }
}

impl<F: Fs + 'static> Env<F> {
    pub(super) fn segments(&self) -> Vec<std::path::PathBuf> {
        let dir = self
            .wal_dir
            .path()
            .join(NAMESPACE)
            .join(format!("shard-{SHARD}"));
        let mut segments: Vec<(u64, std::path::PathBuf)> = std::fs::read_dir(dir)
            .map(|entries| {
                entries
                    .map(|entry| entry.unwrap().path())
                    .filter_map(|path| {
                        let base = path
                            .file_name()?
                            .to_str()?
                            .strip_suffix(".txnx")?
                            .parse()
                            .ok()?;
                        Some((base, path))
                    })
                    .collect()
            })
            .unwrap_or_default();
        segments.sort();
        segments.into_iter().map(|(_, path)| path).collect()
    }

    pub(super) fn corrupt_record(&self, segment: &Path, index: usize) {
        let mut corrupted = std::fs::read(segment).unwrap();
        let mut at = 0;
        for _ in 0..index {
            let size = u32::from_be_bytes(corrupted[at..at + 4].try_into().unwrap()) as usize;
            at += 12 + size;
        }
        corrupted[at + 12] ^= 0xff;
        std::fs::write(segment, corrupted).unwrap();
    }
}

impl Env<SimFs> {
    pub(super) async fn follower_failing_to_read(
        &self,
    ) -> (wal::Factory, Rc<FollowerController<SimFs>>, i64) {
        let wal = trimming_wal_factory(
            &self.runtime,
            self.wal_dir.path(),
            Duration::from_secs(3600),
        );
        let open = async || {
            FollowerController::new(
                Rc::clone(&self.kv),
                &wal,
                self.runtime.clone(),
                NAMESPACE,
                SHARD,
                None,
            )
            .await
            .unwrap()
        };
        let fc = open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = self.append_entries(&fc, 1);
        let value = "v".repeat(1000);
        let mut last = -1;
        while self.segments().len() < 2 {
            last += 1;
            let key = format!("key-{last:03}");
            stream
                .add_request(add_request(1, last, &[(&key, &value)], INVALID_OFFSET))
                .await;
            assert_eq!(stream.get_response().await, last);
        }
        stream.cancel().await.unwrap_err();
        fc.close().await.unwrap();
        self.corrupt_record(&self.segments()[0], 5);
        let fc = open().await;
        truncate(&fc, 1, 1, last).await.unwrap();
        (wal, fc, last)
    }
}

impl<F: Fs + 'static> Env<F> {
    pub(super) fn block_wal(&self) {
        let shard = self
            .wal_dir
            .path()
            .join(NAMESPACE)
            .join(format!("shard-{SHARD}"));
        std::fs::create_dir_all(&shard).unwrap();
        std::fs::rename(&shard, shard.with_extension("blocked")).unwrap();
        std::fs::write(&shard, b"blocked").unwrap();
    }

    pub(super) fn unblock_wal(&self) {
        let shard = self
            .wal_dir
            .path()
            .join(NAMESPACE)
            .join(format!("shard-{SHARD}"));
        std::fs::remove_file(&shard).unwrap();
        std::fs::rename(shard.with_extension("blocked"), &shard).unwrap();
    }
}
