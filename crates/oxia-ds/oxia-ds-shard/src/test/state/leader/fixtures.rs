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

//! The shared fixtures of the leader's tests: the environment of a test, and its simulation.

use crate::state::leader::quorum::Quorum;
use crate::state::leader::session::Sessions;
use crate::transport::ReplicationProvider;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Wake, Waker};
use std::time::Duration;

use buffa::Message;
use fanwal::{Buffer, Log as Wal};
use oxia_ds_db::kvstore::tests::new_sim_fs;
use oxia_ds_db::tests::{follow, put, puts, record_term, stored_checksum, write_entry};
use oxia_ds_db::{Database, DatabaseReader, Db, Factory, INVALID_OFFSET, TermConfig};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{NotificationBatch, NotificationsRequestView};
use oxia_proto::replication::{Feature, LogEntry};
use oxia_rt::{JoinHandle, spawn};
use roble::Fs;
use roble::sim::SimFs;

use super::requests::{become_leader, get, new_term, write};
use crate::director::tests::closing_well;
use crate::error::ShardError;
use crate::log::tests::{
    TempDir, append, databases, log_buffer, log_config, log_config_with, open_log,
    without_retention,
};
use crate::state::leader::Leader;
use crate::tests::files::Files;
use crate::tests::files::Leading;
use crate::tests::new_shard;
use crate::transport::tests::FakeReplicationProvider;
use crate::{DirectorConfig, LeaderCount, LogConfig, Shard};

pub(crate) const NAMESPACE: &str = "default";

pub(crate) const SHARD: i64 = 1;

pub(crate) type Lc<F = SimFs> = Shard<F, FakeReplicationProvider>;

pub(crate) struct Env {
    pub(crate) databases: Rc<Factory<SimFs>>,
    pub(crate) fs: SimFs,
    pub(in crate::state::leader) wal: LogConfig,
    pub(in crate::state::leader) log_buffer: Buffer,
    /// The directory of the logs, which the copies of the environment share.
    pub(crate) wal_dir: Rc<TempDir>,
    pub(crate) replication_provider: Rc<FakeReplicationProvider>,
    pub(in crate::state::leader) checksum_interval: Option<Duration>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Leader<F, R> {
    pub(crate) fn quorum(&self) -> &Rc<Quorum<F, R>> {
        &self.quorum
    }

    pub(crate) fn sessions(&self) -> &Sessions {
        &self.sessions
    }
}

/// The leader that `shard` is.
pub(in crate::state::leader) fn leader_of(shard: &Lc) -> Leading<SimFs, FakeReplicationProvider> {
    shard.leader()
}

impl Env {
    pub(crate) fn config(&self) -> DirectorConfig<SimFs, FakeReplicationProvider> {
        DirectorConfig {
            databases: Rc::clone(&self.databases),
            log_config: self.wal.clone(),
            log_buffer: self.log_buffer.clone(),
            replication_provider: Rc::clone(&self.replication_provider),
            checksum_interval: self.checksum_interval,
            leaders: LeaderCount::default(),
        }
    }

    /// The shard, of a new director, which no call opened yet.
    pub(crate) fn shard(&self) -> Lc {
        self.shard_in(NAMESPACE)
    }

    /// As [`shard`](Self::shard), in `namespace`.
    pub(crate) fn shard_in(&self, namespace: &str) -> Lc {
        new_shard(SHARD, namespace, self.config())
    }

    /// The log and the database of the shard, for a test of a state that no shard has.
    pub(in crate::state::leader) async fn open_files(&self) -> Files {
        let shard = self.shard();
        let key_sorting = Some(Encoder::Hierarchical);
        let opened = shard.open_files(key_sorting).await;
        (shard, opened.unwrap())
    }

    /// The leader of term 1, alone.
    pub(in crate::state::leader) async fn lead_alone(&self) -> Lc {
        let (shard, files) = self.open_files().await;
        shard.begin(files);
        super::requests::new_term(&shard, 1).await.unwrap();
        super::requests::become_leader(&shard, 1, 1, &[])
            .await
            .unwrap();
        shard
    }

    pub(crate) async fn open(&self) -> Lc {
        self.open_with(Encoder::Hierarchical).await
    }

    /// The shard of `namespace`, whose metrics no other test's share.
    pub(crate) async fn open_in(&self, namespace: &str) -> Lc {
        let lc = self.shard_in(namespace);
        let opened = lc.open(Some(Encoder::Hierarchical)).await;
        opened.unwrap();
        lc
    }

    pub(crate) async fn open_with(&self, key_sorting: Encoder) -> Lc {
        let lc = self.shard();
        lc.open(Some(key_sorting)).await.unwrap();
        lc
    }

    pub(crate) async fn open_cold(&self) -> Lc {
        self.cold().open().await
    }

    pub(super) async fn cold_leader(&self) -> Lc {
        let lc = self.reopen_cold(self.leader(1).await).await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        lc
    }

    pub(super) async fn reopen_cold(&self, lc: Lc) -> Lc {
        let value = "v".repeat(1024);
        for i in 0..200 {
            let request = puts(vec![put(format!("k{i:03}"), &value)]);
            lc.write_and_wait(request).await.unwrap();
        }
        lc.close().await;
        self.open_cold().await
    }

    /// The database of `follower`, once it applied the entries that `lc` sent it.
    pub(super) async fn follower_db(&self, lc: &Lc, follower: &str) -> Db<SimFs> {
        let key_sorting = Some(Encoder::Hierarchical);
        let mut db = oxia_ds_db::tests::open(&self.databases, follower, SHARD, key_sorting).await;
        let last = lc.log().await.last_offset();
        self.apply_sent(follower, &mut db, last).await;
        db
    }

    /// Applies to `db`, the one of `follower`, the entries that a leader sent it, up to `last`.
    pub(in crate::state::leader) async fn apply_sent<F: Fs>(
        &self,
        follower: &str,
        db: &mut Db<F>,
        last: i64,
    ) {
        self.eventually(async || self.replication_provider.sent(follower).contains(&last))
            .await;
        for entry in self.replication_provider.entries(follower) {
            // A stream sends again what the one before it did
            if entry.offset > db.reader().applied_offset() {
                follow(db, &entry).await.unwrap();
            }
        }
        assert_eq!(db.reader().applied_offset(), last);
    }

    pub(super) async fn assert_same_as(&self, lc: &Lc, follower: &Db<SimFs>) {
        let db = lc.db().await.unwrap();
        for key in ["k000", "k100", "k101", "k199"] {
            assert_eq!(get(&db, key).await, get(follower, key).await, "{key}");
        }
        let checksum = stored_checksum(&db).await;
        assert_eq!(checksum, stored_checksum(follower).await);
    }

    pub(crate) async fn leader(&self, term: i64) -> Lc {
        let lc = self.open().await;
        new_term(&lc, term).await.unwrap();
        become_leader(&lc, term, 1, &[]).await.unwrap();
        lc
    }

    /// The leader of term 1, of replication factor 1, with the key sorting
    /// `key_sorting`, whose ensemble supports `features`.
    pub(super) async fn leader_with(&self, key_sorting: Encoder, features: &[Feature]) -> Lc {
        let lc = self.open_with(key_sorting).await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, features).await.unwrap();
        lc
    }

    pub(crate) async fn open_db(&self) -> Db<SimFs> {
        let key_sorting = Some(Encoder::Hierarchical);
        oxia_ds_db::tests::open(&self.databases, NAMESPACE, SHARD, key_sorting).await
    }

    pub(crate) async fn eventually(&self, condition: impl AsyncFn() -> bool) {
        for _ in 0..1000 {
            if condition().await {
                return;
            }
            oxia_rt::sleep(Duration::from_millis(10)).await;
        }
        panic!("the condition never held");
    }

    pub(super) async fn update_term(&self, term: i64) {
        let mut db = self.open_db().await;
        record_term(&mut db, term, &TermConfig::default(), 0)
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    /// Applies `entry` to the database of the shard, at any offset, as a snapshot can bring it.
    pub(super) async fn apply(&self, entry: &LogEntry) {
        let mut db = self.open_db().await;
        oxia_ds_db::tests::apply(&mut db, entry, None)
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    pub(in crate::state::leader) async fn append_writes(&self, offsets: std::ops::Range<i64>) {
        for offset in offsets {
            let request = puts(vec![put(format!("key-{offset}"), "v")]);
            self.append(&write_entry(offset, request)).await;
        }
    }

    /// Opens the log of the shard of `namespace`, which starts at 0.
    pub(crate) async fn open_wal(&self, namespace: &str) -> Wal {
        let opened = open_log(&self.wal, namespace, SHARD, INVALID_OFFSET);
        opened.await.unwrap().wal().clone()
    }

    /// Appends `entry` to the log of the shard: a log that ends before it
    /// starts over at it.
    pub(in crate::state::leader) async fn append(&self, entry: &LogEntry) {
        let wal = self.open_wal(NAMESPACE).await;
        if wal.next_offset() < entry.offset as u64 {
            wal.reset(entry.offset as u64, 0).await.unwrap();
        }
        append(&wal, entry).await.unwrap();
        wal.close().await.unwrap();
    }
}

pub(crate) async fn simulate<T>(test: impl AsyncFnOnce(Env) -> T) -> T {
    closing_well(async { test(Env::new()).await }).await
}

impl Env {
    fn new() -> Self {
        let fs = new_sim_fs();
        let wal_dir = Rc::new(TempDir::new("leader"));
        Env {
            databases: databases(fs.clone(), "data"),
            fs,
            wal: log_config(&wal_dir.0),
            log_buffer: log_buffer(),
            wal_dir,
            replication_provider: Rc::default(),
            checksum_interval: None,
        }
    }
}

impl Env {
    /// Seeds the shard with the writes 0 to `db_offset` in its database, of
    /// term `db_term`, and those up to 9 in its log from `wal_first_offset`,
    /// if not -1: those before `wal_term_two_offset` of term 1, the others of
    /// term 2.
    pub(super) async fn seed(
        &self,
        wal_first_offset: i64,
        wal_term_two_offset: i64,
        db_offset: i64,
        db_term: i64,
    ) {
        for offset in 0..10 {
            let mut entry = write_entry(offset, puts(vec![put("my-key", "")]));
            entry.term = if offset < wal_term_two_offset { 1 } else { 2 };
            if wal_first_offset != INVALID_OFFSET && offset >= wal_first_offset {
                self.append(&entry).await;
            }
            if offset <= db_offset {
                self.apply(&entry).await;
            }
        }
        self.update_term(db_term).await;
    }

    pub(super) async fn leader_with_wal_after(
        &self,
        wal_first_offset: i64,
        wal_term_two_offset: i64,
    ) -> Lc {
        self.seed(wal_first_offset, wal_term_two_offset, 9, 2).await;
        let lc = self.open().await;
        new_term(&lc, 3).await.unwrap();
        lc
    }

    /// The leader of term 3, of replication factor 2 and without followers,
    /// whose log holds the entries 0 and 1 of term 1 and the entry 2 of term
    /// 2, all committed.
    pub(super) async fn leader_with_term_history(&self) -> Lc {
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
            oxia_rt::sleep(Duration::from_secs(1)).await;
            assert!(
                self.replication_provider.entries(follower).is_empty(),
                "the follower got entries"
            );
            assert!(
                self.replication_provider
                    .snapshots
                    .borrow()
                    .iter()
                    .any(|call| call.follower == follower),
                "the follower got no snapshot"
            );
            return;
        }
        self.eventually(async || !self.replication_provider.entries(follower).is_empty())
            .await;
        assert_eq!(
            self.replication_provider.entries(follower)[0].offset,
            first_append
        );
    }
}

/// A subscription to the notifications of a leader: its task, which dropping
/// cancels, and how it ended, once it did.
pub(super) struct Subscription {
    _task: JoinHandle<()>,
    ended: Rc<RefCell<Option<Result<(), ShardError>>>>,
}

impl Subscription {
    pub(super) fn is_finished(&self) -> bool {
        self.ended.borrow().is_some()
    }

    pub(super) async fn join(self, env: &Env) -> Result<(), ShardError> {
        env.eventually(async || self.is_finished()).await;
        self.ended.borrow_mut().take().unwrap()
    }
}

impl Env {
    /// Subscribes to the notifications of `lc` after `start`.
    pub(super) fn subscribe(
        &self,
        lc: &Lc,
        start: Option<i64>,
    ) -> (Subscription, Rc<RefCell<Vec<NotificationBatch>>>) {
        let batches = Rc::new(RefCell::new(Vec::new()));
        let ended = Rc::new(RefCell::new(None));
        let task = spawn({
            let (lc, batches, ended) = (lc.clone(), Rc::clone(&batches), Rc::clone(&ended));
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
    pub(super) async fn try_open(&self) -> Result<Lc, ShardError> {
        let lc = self.shard();
        lc.open(Some(Encoder::Hierarchical)).await?;
        Ok(lc)
    }

    /// The environment with segments of `segment_size` in its logs: small
    /// ones for a test that fills one.
    pub(in crate::state::leader) fn with_segment_size(self, segment_size: u64) -> Env {
        Env {
            wal: log_config_with(&self.wal_dir.0, segment_size),
            ..self
        }
    }

    /// The environment whose logs trim the entries once they are applied.
    pub(in crate::state::leader) fn without_retention(self) -> Env {
        Env {
            wal: without_retention(self.wal),
            ..self
        }
    }

    /// The environment whose leaders record their checksums every `interval`.
    pub(in crate::state::leader) fn with_checksum_interval(self, interval: Duration) -> Env {
        Env {
            checksum_interval: Some(interval),
            ..self
        }
    }

    pub(crate) fn cold(&self) -> Env {
        Env {
            databases: databases(self.fs.clone(), "data"),
            fs: self.fs.clone(),
            wal: log_config(&self.wal_dir.0),
            log_buffer: self.log_buffer.clone(),
            wal_dir: Rc::clone(&self.wal_dir),
            replication_provider: Rc::clone(&self.replication_provider),
            checksum_interval: self.checksum_interval,
        }
    }

    pub(in crate::state::leader) async fn failing_at<T>(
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

    /// Flips a byte of the entry at `offset` of the log, whose first segment
    /// starts at 0: its record fails its CRC.
    pub(super) async fn corrupt_wal_entry(&self, offset: usize) {
        let path = self.wal_dir.0.join("default/shard-1/0.txnx");
        let mut bytes = std::fs::read(&path).unwrap();
        // A record of the Go WAL: its size, its previous CRC and its CRC, then
        // its payload
        let mut position = 0;
        for _ in 0..offset {
            let size: [u8; 4] = bytes[position..position + 4].try_into().unwrap();
            position += 12 + u32::from_be_bytes(size) as usize;
        }
        bytes[position + 12] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();
    }
}

pub(in crate::state::leader) async fn for_each_failing_op(mut test: impl AsyncFnMut(u64) -> bool) {
    let mut n = 1;
    while test(n).await {
        n += 1;
    }
}

/// What a task wakes, and panics of it: whoever keeps a promise of a future that this polled.
pub(crate) fn panicking_waker() -> Waker {
    struct Panics;
    impl Wake for Panics {
        fn wake(self: Arc<Self>) {
            panic!("the one who waits for the answer");
        }
    }
    Waker::from(Arc::new(Panics))
}
