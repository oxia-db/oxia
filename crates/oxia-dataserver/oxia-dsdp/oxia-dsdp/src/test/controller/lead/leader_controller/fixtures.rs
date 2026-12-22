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

//! The shared fixtures of the leader controller's tests: the environment of a test, and its simulation.

use buffa::Message;
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, GetRequestView, GetResponse, NotificationBatch, Status,
};
use roble::sim::SimFs;
use std::path::Path;
use std::time::Duration;
use tempfile::TempDir;

use crate::controller::statemachine::tests::write_entry;
use crate::rpc::rpc_provider::tests::FakeReplicationRpc;
use oxia_db::NoOpCallback;
use oxia_db::kvstore::{Factory, FactoryOptions, GetBuf, StoreEnv};
use oxia_db::tests::{put, puts};

use super::requests::{become_leader, get, new_term, write};
use crate::controller::lead::WrapperUpdateCallback;
use crate::controller::lead::leader_controller::error::LeaderError;
use crate::controller::lead::leader_controller::leader_controller::LeaderController;
use crate::controller::lead::session_manager::Sessions;
use crate::controller::statemachine::apply_log_entry;
use crate::rpc::rpc_provider::ReplicationRpc;
use buffa::MessageView;
use oxia_db::{Db, TermOptions};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{NotificationsRequestView, WriteResponse};
use oxia_proto::replication::{Feature, LogEntry, LogEntryView};
use oxia_rt::{JoinHandle, Runtime};
use oxia_wal::{self as wal, CommitOffsetProvider, INVALID_OFFSET};
use roble::Fs;
use std::cell::RefCell;
use std::rc::Rc;

pub(crate) const NAMESPACE: &str = "default";

pub(crate) const SHARD: i64 = 1;

pub(crate) type Lc = LeaderController<SimFs, FakeReplicationRpc>;

pub(crate) struct Env {
    pub(crate) kv: Rc<Factory<SimFs>>,
    pub(crate) fs: SimFs,
    pub(in crate::controller::lead::leader_controller) wal: wal::Factory,
    pub(crate) wal_dir: Rc<TempDir>,
    pub(crate) runtime: Runtime,
    pub(crate) rpc: Rc<FakeReplicationRpc>,
}

impl Env {
    pub(crate) async fn open(&self) -> Rc<Lc> {
        self.open_with(Encoder::Hierarchical).await
    }

    /// A leader of the shard of `namespace`, whose metrics no other test's
    /// share.
    pub(crate) async fn open_in(&self, namespace: &str) -> Rc<Lc> {
        LeaderController::open(
            &self.kv,
            &self.wal,
            self.runtime.clone(),
            Rc::clone(&self.rpc),
            namespace,
            SHARD,
            Some(Encoder::Hierarchical),
        )
        .await
        .unwrap()
    }

    pub(crate) async fn open_with(&self, key_sorting: Encoder) -> Rc<Lc> {
        LeaderController::open(
            &self.kv,
            &self.wal,
            self.runtime.clone(),
            Rc::clone(&self.rpc),
            NAMESPACE,
            SHARD,
            Some(key_sorting),
        )
        .await
        .unwrap()
    }

    pub(crate) async fn open_cold(&self) -> Rc<Lc> {
        let kv = Factory::new(
            StoreEnv::new(self.fs.clone(), self.runtime.clone()),
            FactoryOptions {
                data_dir: "data".into(),
                cache_size_mb: 1,
                use_wal: false,
                sync_data: false,
            },
        );
        LeaderController::open(
            &Rc::new(kv),
            &self.wal,
            self.runtime.clone(),
            Rc::clone(&self.rpc),
            NAMESPACE,
            SHARD,
            Some(Encoder::Hierarchical),
        )
        .await
        .unwrap()
    }

    pub(super) async fn cold_leader(&self) -> Rc<Lc> {
        let lc = self.reopen_cold(self.leader(1).await).await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        lc
    }

    pub(super) async fn reopen_cold(&self, lc: Rc<Lc>) -> Rc<Lc> {
        let value = "v".repeat(1024);
        for i in 0..200 {
            let request = puts(vec![put(format!("k{i:03}"), &value)]);
            lc.write(request).await.unwrap();
        }
        Rc::into_inner(lc).unwrap().close().await.unwrap();
        self.open_cold().await
    }

    pub(super) async fn follower_db(&self, lc: &Lc, follower: &str) -> Db<SimFs> {
        let last = lc.wal.last_offset();
        self.eventually(|| self.rpc.sent(follower).contains(&last))
            .await;
        let db = Db::open(&self.kv, follower, SHARD, Some(Encoder::Hierarchical))
            .await
            .unwrap();
        let mut callback = WrapperUpdateCallback::default();
        let mut applied = INVALID_OFFSET;
        for entry in self.rpc.entries(follower) {
            if entry.offset <= applied {
                continue;
            }
            assert_eq!(entry.offset, applied + 1);
            let bytes = entry.encode_to_vec();
            let view = LogEntryView::decode_view(&bytes).unwrap();
            apply_log_entry(&db, &view, &mut callback, &mut WriteResponse::default())
                .await
                .unwrap();
            applied = entry.offset;
        }
        db
    }

    pub(super) async fn assert_same_as(&self, lc: &Lc, follower: &Db<SimFs>) {
        let db = lc.db().unwrap();
        for key in ["k000", "k100", "k101", "k199"] {
            assert_eq!(get(&db, key).await, get(follower, key).await, "{key}");
        }
        assert_eq!(db.checksum(), follower.checksum());
    }

    pub(in crate::controller::lead::leader_controller) async fn leader(&self, term: i64) -> Rc<Lc> {
        let lc = self.open().await;
        new_term(&lc, term).await.unwrap();
        become_leader(&lc, term, 1, &[]).await.unwrap();
        lc
    }

    /// The leader of term 1, of replication factor 1, with the key sorting
    /// `key_sorting`, whose ensemble supports `features`.
    pub(super) async fn leader_with(&self, key_sorting: Encoder, features: &[Feature]) -> Rc<Lc> {
        let lc = self.open_with(key_sorting).await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, features).await.unwrap();
        lc
    }

    pub(crate) async fn open_db(&self) -> Db<SimFs> {
        Db::open(&self.kv, NAMESPACE, SHARD, Some(Encoder::Hierarchical))
            .await
            .unwrap()
    }

    pub(crate) async fn open_cold_db(&self) -> Db<SimFs> {
        let kv = Factory::new(
            StoreEnv::new(self.fs.clone(), self.runtime.clone()),
            FactoryOptions {
                data_dir: "data".into(),
                cache_size_mb: 1,
                use_wal: false,
                sync_data: false,
            },
        );
        Db::open(&kv, NAMESPACE, SHARD, Some(Encoder::Hierarchical))
            .await
            .unwrap()
    }

    pub(crate) async fn eventually(&self, condition: impl Fn() -> bool) {
        for _ in 0..1000 {
            if condition() {
                return;
            }
            self.runtime.sleep(Duration::from_millis(10)).await;
        }
        panic!("the condition never held");
    }

    pub(super) async fn update_term(&self, term: i64) {
        let db = self.open_db().await;
        db.update_term(term, &TermOptions::default(), 0)
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    pub(super) async fn apply(&self, entry: &LogEntry) {
        let db = self.open_db().await;
        let bytes = entry.encode_to_vec();
        let view = LogEntryView::decode_view(&bytes).unwrap();
        apply_log_entry(&db, &view, &mut NoOpCallback, &mut WriteResponse::default())
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    pub(super) async fn append_writes(&self, offsets: std::ops::Range<i64>) {
        for offset in offsets {
            let request = puts(vec![put(format!("key-{offset}"), "v")]);
            self.append(&write_entry(offset, request)).await;
        }
    }

    pub(super) async fn append(&self, entry: &LogEntry) {
        let wal = self
            .wal
            .new_wal(NAMESPACE, SHARD, NoProvider)
            .await
            .unwrap();
        wal.append(entry).await.unwrap();
        wal.close().await.unwrap();
    }
}

pub(crate) struct NoProvider;

impl CommitOffsetProvider for NoProvider {
    fn commit_offset(&self) -> i64 {
        INVALID_OFFSET
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }
}

pub(crate) fn simulate<T>(test: impl AsyncFnOnce(Env) -> T) -> T {
    oxia_db::tests::logged(|| {
        Runtime::block_on_compio(async move |runtime| test(Env::new(runtime)).await)
            .expect("compio starts")
    })
}

impl Env {
    fn new(runtime: Runtime) -> Self {
        let fs = SimFs::new();
        let kv = Factory::new(
            StoreEnv::new(fs.clone(), runtime.clone()),
            FactoryOptions {
                data_dir: "data".into(),
                cache_size_mb: 1,
                use_wal: false,
                sync_data: false,
            },
        );
        let wal_dir = Rc::new(tempfile::tempdir().unwrap());
        let wal = wal_factory(&runtime, wal_dir.path());
        Env {
            kv: Rc::new(kv),
            fs,
            wal,
            wal_dir,
            runtime,
            rpc: Rc::default(),
        }
    }
}

impl Env {
    /// Seeds the shard with the writes 0 to 9 in its database, of term
    /// `db_term`, and in its log from `wal_first_offset`, if not -1: those
    /// before `wal_term_two_offset` of term 1, the others of term 2.
    pub(super) async fn seed(&self, wal_first_offset: i64, wal_term_two_offset: i64, db_term: i64) {
        for offset in 0..10 {
            let mut entry = write_entry(offset, puts(vec![put("my-key", "")]));
            entry.term = if offset < wal_term_two_offset { 1 } else { 2 };
            if wal_first_offset != INVALID_OFFSET && offset >= wal_first_offset {
                self.append(&entry).await;
            }
            self.apply(&entry).await;
        }
        self.update_term(db_term).await;
    }

    pub(super) async fn leader_with_wal_after(
        &self,
        wal_first_offset: i64,
        wal_term_two_offset: i64,
    ) -> Rc<Lc> {
        self.seed(wal_first_offset, wal_term_two_offset, 2).await;
        let lc = self.open().await;
        new_term(&lc, 3).await.unwrap();
        lc
    }

    /// The leader of term 3, of replication factor 2 and without followers,
    /// whose log holds the entries 0 and 1 of term 1 and the entry 2 of term
    /// 2, all committed.
    pub(super) async fn leader_with_term_history(&self) -> Rc<Lc> {
        let lc = self.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        write(&lc, "a").await.unwrap();
        write(&lc, "b").await.unwrap();
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        write(&lc, "c").await.unwrap();
        new_term(&lc, 3).await.unwrap();
        become_leader(&lc, 3, 2, &[]).await.unwrap();
        lc
    }

    /// Checks the first entry that `follower` gets, or that it gets none for
    /// -1, as it needs a snapshot.
    pub(super) async fn check_first_append(&self, follower: &str, first_append: i64) {
        if first_append == INVALID_OFFSET {
            self.runtime.sleep(Duration::from_secs(1)).await;
            assert!(
                self.rpc.entries(follower).is_empty(),
                "the follower got entries"
            );
            assert!(
                self.rpc
                    .snapshots
                    .borrow()
                    .iter()
                    .any(|call| call.follower == follower),
                "the follower got no snapshot"
            );
            return;
        }
        self.eventually(|| !self.rpc.entries(follower).is_empty())
            .await;
        assert_eq!(self.rpc.entries(follower)[0].offset, first_append);
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    pub(in crate::controller::lead) async fn flush_db(&self) {
        self.db().unwrap().flush().await.unwrap();
    }

    /// The sessions of the term that the shard leads.
    pub(in crate::controller::lead) fn leading_sessions(&self) -> Rc<Sessions> {
        Rc::clone(&self.state.borrow().leading.as_ref().unwrap().sessions)
    }

    /// The value of the record at `key`, or `None` if there is none.
    pub(crate) async fn value_of(&self, key: &[u8]) -> Option<Vec<u8>> {
        let request = GetRequest {
            key: key.to_vec(),
            include_value: true,
            ..GetRequest::default()
        };
        let bytes = request.encode_to_vec();
        let view = GetRequestView::decode_view(&bytes).unwrap();
        let mut response = GetResponse::default();
        self.db()
            .unwrap()
            .get(&view, &mut GetBuf::new(), &mut response)
            .await
            .unwrap();
        (response.status == Status::OK).then(|| response.value.unwrap_or_default())
    }
}

/// A subscription to the notifications of a leader: its task, which dropping
/// cancels, and how it ended, once it did.
pub(super) struct Subscription {
    _task: JoinHandle<()>,
    ended: Rc<RefCell<Option<Result<(), LeaderError>>>>,
}

impl Subscription {
    pub(super) fn is_finished(&self) -> bool {
        self.ended.borrow().is_some()
    }

    pub(super) async fn join(self, env: &Env) -> Result<(), LeaderError> {
        env.eventually(|| self.is_finished()).await;
        self.ended.borrow_mut().take().unwrap()
    }
}

impl Env {
    /// Subscribes to the notifications of `lc` after `start`.
    pub(super) fn subscribe(
        &self,
        lc: &Rc<Lc>,
        start: Option<i64>,
    ) -> (Subscription, Rc<RefCell<Vec<NotificationBatch>>>) {
        let batches = Rc::new(RefCell::new(Vec::new()));
        let ended = Rc::new(RefCell::new(None));
        let task = self.runtime.spawn({
            let (lc, batches, ended) = (Rc::clone(lc), Rc::clone(&batches), Rc::clone(&ended));
            async move {
                let request = NotificationsRequestView {
                    shard: SHARD,
                    start_offset_exclusive: start,
                    ..NotificationsRequestView::default()
                };
                let result = lc
                    .get_notifications(&request, async |offset, bytes: &[u8]| {
                        let batch = NotificationBatch::decode(&mut &bytes[..]).unwrap();
                        assert_eq!(batch.offset, offset);
                        batches.borrow_mut().push(batch);
                        Ok(())
                    })
                    .await;
                *ended.borrow_mut() = Some(result);
            }
        });
        (Subscription { _task: task, ended }, batches)
    }
}

impl Env {
    pub(super) async fn try_open(&self) -> Result<Rc<Lc>, LeaderError> {
        LeaderController::open(
            &self.kv,
            &self.wal,
            self.runtime.clone(),
            Rc::clone(&self.rpc),
            NAMESPACE,
            SHARD,
            Some(Encoder::Hierarchical),
        )
        .await
    }

    pub(in crate::controller::lead::leader_controller) fn cold(&self) -> Env {
        let kv = Factory::new(
            StoreEnv::new(self.fs.clone(), self.runtime.clone()),
            FactoryOptions {
                data_dir: "data".into(),
                cache_size_mb: 1,
                use_wal: false,
                sync_data: false,
            },
        );
        Env {
            kv: Rc::new(kv),
            fs: self.fs.clone(),
            wal: wal_factory(&self.runtime, self.wal_dir.path()),
            wal_dir: Rc::clone(&self.wal_dir),
            runtime: self.runtime.clone(),
            rpc: Rc::clone(&self.rpc),
        }
    }

    pub(in crate::controller::lead::leader_controller) async fn failing_at<T>(
        &self,
        n: u64,
        call: impl AsyncFnOnce() -> T,
    ) -> (T, bool) {
        let ops = self.fs.ops();
        self.fs.fail_at(n);
        let result = call().await;
        self.fs.stop_failing();
        (result, self.fs.ops() - ops >= n)
    }

    pub(super) async fn corrupt_wal_entry(&self, offset: usize) {
        let path = self.wal_dir.path().join("default/shard-1/0.txnx");
        let mut segment = std::fs::read(&path).unwrap();
        let mut position = 0;
        for _ in 0..offset {
            let size = u32::from_be_bytes(segment[position..position + 4].try_into().unwrap());
            position += RECORD_HEADER_SIZE + size as usize;
        }
        segment[position + RECORD_HEADER_SIZE] ^= 0xff;
        std::fs::write(&path, segment).unwrap();
    }
}

const RECORD_HEADER_SIZE: usize = 12;

pub(crate) fn wal_factory(runtime: &Runtime, dir: &Path) -> wal::Factory {
    wal::Factory::new(
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: dir.to_path_buf(),
            log: wal::Options {
                segment_size: 128 * 1024,
                ..wal::Options::default()
            },
            ..wal::FactoryOptions::default()
        },
    )
}

pub(in crate::controller::lead::leader_controller) fn for_each_failing_op(
    mut test: impl FnMut(u64) -> bool,
) {
    let mut n = 1;
    while test(n) {
        n += 1;
    }
}

pub(crate) fn trimming_wal_factory(
    runtime: &Runtime,
    dir: &Path,
    retention: Duration,
) -> wal::Factory {
    wal::Factory::new(
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: dir.to_path_buf(),
            log: wal::Options {
                segment_size: 64 * 1024,
                ..wal::Options::default()
            },
            trimmer: wal::TrimmerOptions { retention },
            ..wal::FactoryOptions::default()
        },
    )
}

impl Env {
    pub(crate) fn block_wal(&self) {
        let shard = self
            .wal_dir
            .path()
            .join(NAMESPACE)
            .join(format!("shard-{SHARD}"));
        std::fs::create_dir_all(&shard).unwrap();
        std::fs::rename(&shard, shard.with_extension("blocked")).unwrap();
        std::fs::write(&shard, b"blocked").unwrap();
    }

    pub(crate) fn unblock_wal(&self) {
        let shard = self
            .wal_dir
            .path()
            .join(NAMESPACE)
            .join(format!("shard-{SHARD}"));
        std::fs::remove_file(&shard).unwrap();
        std::fs::rename(shard.with_extension("blocked"), &shard).unwrap();
    }

    pub(crate) fn set_wal_read_only(&self, read_only: bool) {
        use std::os::unix::fs::PermissionsExt;
        let mode = if read_only { 0o555 } else { 0o755 };
        let namespace = self.wal_dir.path().join(NAMESPACE);
        std::fs::set_permissions(namespace, std::fs::Permissions::from_mode(mode)).unwrap();
    }
}

pub(crate) async fn close_wal<F: Fs + 'static, R: ReplicationRpc + 'static>(
    lc: &LeaderController<F, R>,
) {
    lc.wal.close().await.unwrap();
}
