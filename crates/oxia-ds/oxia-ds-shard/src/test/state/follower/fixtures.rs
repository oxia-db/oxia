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

use buffa::Message;
use compio::driver::{AsyncifyPool, DriverType, ProactorBuilder};
use compio::runtime::RuntimeBuilder;
use oxia_proto::replication::{Ack, Append, LogEntry, SnapshotChunk};
use oxia_rt::{JoinHandle, spawn};
use roble::{Access, Disk, ReadBuf};

use std::rc::Rc;

use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::HashRange;
use oxia_proto::replication::SnapshotResponse;
use roble::Fs;

use crate::director::tests::closing_well;
use crate::error::ShardError;
use crate::log::tests::{
    TempDir as WalDir, append_all, databases, log_buffer, log_config_with, open_log,
    without_retention,
};
use crate::tests::files::OpenFiles;
use crate::tests::new_shard;
use crate::transport::tests::FakeReplicationProvider;
use crate::{
    Director, DirectorConfig, FencedHead, LeaderCount, LogConfig, NewTermConfig, Shard,
    ShardControl, ShardDirector, ShardReplication, ShardStatus, SplitRange,
};
use fanwal::Buffer;
use oxia_ds_db::kvstore::tests::{DirFs, FaultFs, TempDir};
pub(super) use oxia_ds_db::tests::log_to_nowhere;
use oxia_ds_db::tests::{CapturedLogs, get, get_value, put, puts, record_term, write_entry};
use oxia_ds_db::{Database, Db, Factory, INVALID_OFFSET, TermConfig};
use oxia_stream::{LocalClient, Replies, Requests};

pub(super) const NAMESPACE: &str = "default";
pub(super) const SHARD: i64 = 0;

pub(super) type Fc<F = DirFs> = Shard<F, FakeReplicationProvider>;

/// The messages that wait for either end of a call: those of a test that reads the acks
/// once it has sent every entry.
pub(super) const AHEAD: usize = 256;

pub(super) struct Env<F: Fs = DirFs> {
    pub(super) databases: Rc<Factory<F>>,
    /// Those of the leader, which its snapshots are of.
    leader_databases: Rc<Factory<F>>,
    pub(super) wal: LogConfig,
    pub(super) log_buffer: Buffer,
    /// The directory of the logs, on the disk: fanwal writes no other.
    pub(super) wal_dir: Rc<WalDir>,
    pub(super) fs: F,
}

impl<F: Fs + 'static> Env<F> {
    pub(super) fn new(fs: F, base_dir: &Path) -> Self {
        Self::with_log(fs, base_dir, Rc::new(WalDir::new("follower")))
    }

    /// As [`new`](Self::new), with the logs in `wal_dir`.
    fn with_log(fs: F, base_dir: &Path, wal_dir: Rc<WalDir>) -> Self {
        let databases_in = |dir| databases(fs.clone(), base_dir.join(dir));
        Env {
            databases: databases_in("data"),
            leader_databases: databases_in("leader"),
            wal: log_config_with(&wal_dir.0, 128 * 1024),
            log_buffer: log_buffer(),
            wal_dir,
            fs,
        }
    }

    pub(super) async fn open(&self) -> Fc<F> {
        self.open_in(NAMESPACE).await
    }

    pub(super) async fn open_in(&self, namespace: &str) -> Fc<F> {
        let fc = self.shard_in(namespace);
        fc.open(None).await.unwrap();
        fc
    }

    /// A director that has the shard assigned.
    pub(super) fn director(&self) -> Director<F, FakeReplicationProvider> {
        let director = Director::new(config(&self.databases, &self.wal, &self.log_buffer));
        director.assign(SHARD);
        director
    }

    /// The shard, which no call opened yet.
    pub(super) fn shard(&self) -> Fc<F> {
        self.shard_in(NAMESPACE)
    }

    pub(super) fn shard_in(&self, namespace: &str) -> Fc<F> {
        let config = config(&self.databases, &self.wal, &self.log_buffer);
        new_shard(SHARD, namespace, config)
    }

    /// The log and the database of the shard, for a test of a state that no shard has.
    pub(super) async fn open_files(&self) -> (Shard<F, FakeReplicationProvider>, OpenFiles<F>) {
        let shard = self.shard();
        let opened = shard.open_files(None).await;
        (shard, opened.unwrap())
    }

    pub(super) async fn open_db(&self) -> Db<F> {
        open_db(&self.databases).await
    }

    /// The database of the leader, which its snapshots are of.
    pub(super) async fn open_leader_db(&self) -> Db<F> {
        open_db(&self.leader_databases).await
    }

    pub(super) async fn write_db(&self, term: i64, offsets: std::ops::Range<i64>) {
        let mut db = self.open_db().await;
        for offset in offsets {
            apply(&mut db, &entry(term, offset)).await;
        }
        record_term(&mut db, term, &TermConfig::default(), 0)
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    pub(super) async fn replicating_follower(&self) -> Fc<F> {
        let fc = self.open().await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, INVALID_OFFSET).await.unwrap();
        fc
    }

    pub(super) async fn append_uncommitted_entries(&self, fc: &Fc<F>, count: i64) {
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
        let opened = open_log(&self.wal, NAMESPACE, SHARD, INVALID_OFFSET).await;
        let wal = opened.unwrap().wal().clone();
        append_all(&wal, offsets.map(|offset| entry(term, offset))).await;
        wal.close().await.unwrap();
    }

    pub(super) async fn follower_with_records(&self) -> Fc<F> {
        self.write_log(1, 0..2).await;
        self.write_db(1, 0..2).await;
        self.open().await
    }

    pub(super) fn append_entries(&self, fc: &Fc<F>, term: i64) -> ReplicateStream {
        self.append_entries_of(fc, term, None)
    }

    /// Opens the stream of a leader of `term`, which `split` observes.
    pub(super) fn append_entries_of(
        &self,
        fc: &Fc<F>,
        term: i64,
        split: Option<SplitRange>,
    ) -> ReplicateStream {
        let (caller, requests, replies) = LocalClient::open(AHEAD);
        let fc = fc.clone();
        let handler = spawn(async move {
            let ended = fc.append_until_end(term, split, requests, replies);
            ended.await
        });
        ReplicateStream { caller, handler }
    }

    pub(super) async fn install_snapshot(
        &self,
        fc: &Fc<F>,
        chunks: &[SnapshotChunk],
    ) -> Result<(), ShardError> {
        self.install_snapshot_of(fc, None, chunks).await
    }

    /// Installs the snapshot of a leader, which `split` observes.
    pub(super) async fn install_snapshot_of(
        &self,
        fc: &Fc<F>,
        split: Option<SplitRange>,
        chunks: &[SnapshotChunk],
    ) -> Result<(), ShardError> {
        let (caller, (requests, replies), sender) = self.send_snapshot(chunks);
        let term = match chunks.first() {
            Some(chunk) => chunk.term,
            None => fc.term().await,
        };
        let handler = {
            let fc = fc.clone();
            spawn(async move { install(&fc, term, split, requests, replies).await })
        };
        let result = handler.await.unwrap();
        drop(sender);
        while let Some(message) = caller.next().await {
            let response = SnapshotResponse::decode_from_slice(&message).unwrap();
            assert_eq!(response.ack_offset, fc.applied_offset().await);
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
            spawn(async move {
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
        let mut db = self.open_leader_db().await;
        for i in 0..=last {
            let entry = write_entry(i, puts(vec![put(format!("key-{i}"), format!("value-{i}"))]));
            apply(&mut db, &entry).await;
        }
        record_term(&mut db, term, &TermConfig::default(), 0)
            .await
            .unwrap();
        db.close().await.unwrap();
        self.leader_chunks(term).await
    }

    pub(super) async fn leader_chunks(&self, term: i64) -> Vec<SnapshotChunk> {
        let dir = self.leader_databases.dir(NAMESPACE, SHARD);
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
        fc: &Fc<F>,
        split: Option<SplitRange>,
        term: i64,
        config: &TermConfig,
    ) {
        let chunks = self.split_test_snapshot_chunks(term, config).await;
        let installed = self.install_snapshot_of(fc, split, &chunks).await;
        installed.unwrap();
    }

    pub(super) async fn split_test_snapshot_chunks(
        &self,
        term: i64,
        config: &TermConfig,
    ) -> Vec<SnapshotChunk> {
        let mut db = self.open_leader_db().await;
        for (offset, key) in SPLIT_TEST_KEYS.iter().enumerate() {
            let value = format!("snapshot-{key}");
            apply(
                &mut db,
                &write_entry(offset as i64, puts(vec![put(key, value)])),
            )
            .await;
        }
        record_term(&mut db, term, config, 0).await.unwrap();
        db.close().await.unwrap();
        self.leader_chunks(term).await
    }

    pub(super) async fn eventually(&self, condition: impl AsyncFn() -> bool) {
        for _ in 0..1000 {
            if condition().await {
                return;
            }
            oxia_rt::sleep(Duration::from_millis(10)).await;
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
        self.handler.await.unwrap()
    }

    pub(super) async fn end(self) -> Result<(), ShardError> {
        self.caller.finish().await;
        self.handler.await.unwrap()
    }

    pub(super) async fn cancel(self) -> Result<(), ShardError> {
        drop(self.caller);
        self.handler.await.unwrap()
    }
}

/// Runs `test` with an environment on [`DirFs`].
pub(super) async fn simulate(test: impl AsyncFnOnce(Env)) {
    closing_well(async { test(Env::sim()).await }).await;
}

pub(super) async fn on_disk<T>(name: &str, test: impl AsyncFnOnce(Env<FaultFs>) -> T) -> T {
    let dir = TempDir::new(name);
    run_on(FaultFs::default(), &dir.0, test).await
}

/// Runs `test` with an environment in `base_dir` of `fs`.
pub(super) async fn run_on<F: Fs + 'static, T>(
    fs: F,
    base_dir: &Path,
    test: impl AsyncFnOnce(Env<F>) -> T,
) -> T {
    let wal_dir = Rc::new(WalDir::new("follower"));
    closing_well(async { test(Env::with_log(fs, base_dir, wal_dir)).await }).await
}

/// As [`run_on`], as one life of the process, on a runtime of its own: none of its tasks outlives
/// it. The logs are in `wal_dir`, where the next life finds them: a crash of `fs` loses nothing of
/// them.
///
/// The process dies as `test` returns. compio runs its tasks once more then, which can start one more
/// operation on the logs each, and never again. What the disk was asked ends first, for the next life to
/// find the logs at rest. A thread asks the disk, not io_uring: as its runtime is dropped, compio
/// frees the buffers of the operations that the kernel still works on, which then writes into memory of
/// others. There is one thread, to know when it has ended, so that no two operations on the logs are
/// under way at the crash.
pub(super) fn run_a_life<F: Fs + 'static, T>(
    fs: F,
    base_dir: &Path,
    wal_dir: &Rc<WalDir>,
    test: impl AsyncFnOnce(Env<F>) -> T,
) -> T {
    let _logged = log_to_nowhere();
    let life = async { test(Env::with_log(fs, base_dir, Rc::clone(wal_dir))).await };
    let disk = AsyncifyPool::new(1, Duration::from_secs(60));
    let mut driver = ProactorBuilder::new();
    driver.driver_type(DriverType::Poll);
    driver.reuse_thread_pool(disk.clone());
    let runtime = RuntimeBuilder::new().with_proactor(driver).build().unwrap();
    let output = runtime.block_on(life);
    // The one thread takes nothing until it has done what it took before
    while disk.dispatch(|| {}).is_err() {
        std::thread::yield_now();
    }
    output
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
    append_all(&fc.wal().await, offsets.map(|offset| entry(term, offset))).await;
}

/// Applies `entry` to `db`, at any offset, as a snapshot can bring it.
pub(super) async fn apply<F: Fs>(db: &mut Db<F>, entry: &LogEntry) {
    oxia_ds_db::tests::apply(db, entry, None).await.unwrap();
}

async fn open_db<F: Fs>(databases: &Factory<F>) -> Db<F> {
    oxia_ds_db::tests::open(databases, NAMESPACE, SHARD, Some(Encoder::Hierarchical)).await
}

pub(super) async fn new_term<F: Fs + 'static>(
    fc: &Fc<F>,
    term: i64,
) -> Result<FencedHead, ShardError> {
    fc.new_term(Some(term), None).await
}

pub(super) async fn new_term_with<F: Fs + 'static>(
    fc: &Fc<F>,
    term: i64,
    config: &NewTermConfig,
) -> Result<FencedHead, ShardError> {
    fc.new_term(Some(term), Some(config.clone())).await
}

pub(super) async fn truncate<F: Fs + 'static>(
    fc: &Fc<F>,
    term: i64,
    head_offset: i64,
) -> Result<i64, ShardError> {
    fc.truncate_after(term, head_offset).await
}

pub(super) async fn get_status<F: Fs + 'static>(fc: &Fc<F>) -> Result<ShardStatus, ShardError> {
    fc.get_status().await
}

/// Whether a stream of the leader is open.
pub(super) async fn is_streaming<F: Fs + 'static>(fc: &Fc<F>) -> bool {
    // It refuses this for the stream first
    let refused = fc.truncate_after(i64::MIN, 0).await;
    matches!(refused, Err(ShardError::StreamAlreadyOpen))
}

/// Installs the snapshot of `requests`, of the leader of `term`.
pub(super) async fn install<F: Fs + 'static>(
    fc: &Fc<F>,
    term: i64,
    split: Option<SplitRange>,
    requests: Requests,
    replies: Replies,
) -> Result<(), ShardError> {
    let installed = fc.install_snapshot(term, split, requests, replies);
    installed.await
}

pub(super) async fn delete<F: Fs + 'static>(fc: &Fc<F>, term: i64) -> Result<(), ShardError> {
    fc.delete(term).await
}

pub(super) fn head(response: &FencedHead) -> (i64, i64) {
    (response.head_entry_id.term, response.head_entry_id.offset)
}

pub(super) async fn read_value<F: Fs + 'static>(fc: &Fc<F>, key: &str) -> Option<String> {
    let record = get(&fc.db().await.unwrap(), &get_value(key)).await.unwrap();
    record.value.map(|value| String::from_utf8(value).unwrap())
}

pub(super) fn natural() -> NewTermConfig {
    NewTermConfig {
        key_sorting: Some(Encoder::Natural),
        ..NewTermConfig::default()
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
    pub(super) fn sim() -> Self {
        Env::new(DirFs::default(), Path::new(""))
    }

    /// The environment whose logs trim the entries once they are applied.
    pub(super) fn without_retention(self) -> Self {
        Env {
            wal: without_retention(self.wal),
            ..self
        }
    }

    pub(super) fn crash(&self, fc: Fc) -> Crashed {
        self.fs.crash();
        // It goes on without its handle, as nothing closes it
        drop(fc);
        Crashed {
            databases: databases(self.fs.clone(), "data"),
            wal: log_config_with(&self.wal_dir.0, 128 * 1024),
            log_buffer: log_buffer(),
            _wal_dir: Rc::clone(&self.wal_dir),
        }
    }
}

pub(super) struct Crashed {
    pub(super) databases: Rc<Factory<DirFs>>,
    pub(super) wal: LogConfig,
    pub(super) log_buffer: Buffer,
    pub(super) _wal_dir: Rc<WalDir>,
}

impl Crashed {
    pub(super) async fn open(&self) -> Fc {
        let fc = self.shard();
        fc.open(None).await.unwrap();
        fc
    }

    /// The shard on what is on disk, which no call opened yet.
    pub(super) fn shard(&self) -> Fc {
        let config = config(&self.databases, &self.wal, &self.log_buffer);
        new_shard(SHARD, NAMESPACE, config)
    }
}

/// The configuration of the director of the shard.
fn config<F: Fs + 'static>(
    databases: &Rc<Factory<F>>,
    wal: &LogConfig,
    log_buffer: &Buffer,
) -> DirectorConfig<F, FakeReplicationProvider> {
    DirectorConfig {
        databases: Rc::clone(databases),
        log_config: wal.clone(),
        log_buffer: log_buffer.clone(),
        replication_provider: Rc::default(),
        checksum_interval: None,
        leaders: LeaderCount::default(),
    }
}

/// The range that the split child keeps of the parent's.
pub(super) fn split_test_range() -> Option<SplitRange> {
    Some(SplitRange {
        hash_range: split_test_hash_range(),
        parent_hash_range: None,
    })
}

/// Whether one of the first installs of the server has a file of its snapshot on disk, beside the database.
pub(super) async fn is_loading<F: Fs + 'static>(env: &Env<F>) -> bool {
    for n in 1..5 {
        let staged = format!("data/snapshots/shard-{SHARD}/install-{n}");
        let files = env.fs.list(Path::new(&staged)).await;
        if files.is_ok_and(|files| !files.is_empty()) {
            return true;
        }
    }
    false
}

/// Waits until an install [is loading](is_loading).
pub(super) async fn a_chunk_is_loaded<F: Fs + 'static>(env: &Env<F>) {
    env.eventually(async || is_loading(env).await).await;
}
