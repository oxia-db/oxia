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

use std::rc::Rc;
use std::time::Duration;

use fanwal::{Buffer, Log as Wal};
use oxia_async::CancellationToken;
use oxia_db::tests::{put, puts, record_term, write_entry};
use oxia_db::{Database, Db, Factory, INVALID_OFFSET, TermConfig};
use oxia_key::compare::Encoder;
use oxia_proto::replication::{Feature, LogEntry};
use oxia_rt::Runtime;
use roble::sim::SimFs;

use super::requests::{become_leader, new_term};
use crate::error::ShardError;
use crate::files::Files;
use crate::log::tests::{
    TempDir, append, databases, log_buffer, log_config, log_config_with, open_log,
};
use crate::rpc::tests::FakeReplicationRpc;
use crate::shard::ShardEnv;
use crate::{Director, DirectorConfig, LogConfig, Shard, ShardDirector, ShardHandle};

pub(crate) const NAMESPACE: &str = "default";

pub(crate) const SHARD: i64 = 1;

pub(crate) type Lc<F = SimFs> = ShardHandle<F, FakeReplicationRpc>;

pub(crate) struct Env {
    pub(crate) databases: Rc<Factory<SimFs>>,
    pub(crate) fs: SimFs,
    pub(in crate::leader) wal: LogConfig,
    pub(in crate::leader) log_buffer: Buffer,
    /// The directory of the logs, which the copies of the environment share.
    pub(crate) wal_dir: Rc<TempDir>,
    pub(crate) runtime: Runtime,
    pub(crate) rpc: Rc<FakeReplicationRpc>,
}

impl Env {
    pub(crate) fn config(&self) -> DirectorConfig<SimFs, FakeReplicationRpc> {
        DirectorConfig {
            runtime: self.runtime.clone(),
            databases: Rc::clone(&self.databases),
            log_config: self.wal.clone(),
            log_buffer: self.log_buffer.clone(),
            rpc: Rc::clone(&self.rpc),
        }
    }

    /// The shard, of a new director, which no call opened yet.
    pub(crate) fn shard(&self) -> Rc<Lc> {
        Director::new(self.config()).get_or_create(SHARD).unwrap()
    }

    /// The files of the shard, for a test of a role that no shard runs.
    pub(in crate::leader) async fn open_files(&self) -> Files<SimFs, FakeReplicationRpc> {
        let (config, ctx) = (Rc::new(self.config()), CancellationToken::new());
        let env = ShardEnv::new(NAMESPACE, SHARD, config, ctx, Rc::default());
        let opened = Files::open(Rc::new(env), Some(Encoder::Hierarchical)).await;
        opened.unwrap()
    }

    pub(crate) async fn open(&self) -> Rc<Lc> {
        self.open_with(Encoder::Hierarchical).await
    }

    /// The shard of `namespace`, whose metrics no other test's share.
    pub(crate) async fn open_in(&self, namespace: &str) -> Rc<Lc> {
        let lc = self.shard();
        let opened = lc.open(namespace, Some(Encoder::Hierarchical)).await;
        opened.unwrap();
        lc
    }

    pub(crate) async fn open_with(&self, key_sorting: Encoder) -> Rc<Lc> {
        let lc = self.shard();
        lc.open(NAMESPACE, Some(key_sorting)).await.unwrap();
        lc
    }

    pub(crate) async fn open_cold(&self) -> Rc<Lc> {
        self.cold().open().await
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
            lc.write_and_wait(request).await.unwrap();
        }
        lc.close().await.unwrap();
        self.open_cold().await
    }

    pub(crate) async fn leader(&self, term: i64) -> Rc<Lc> {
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
        let key_sorting = Some(Encoder::Hierarchical);
        oxia_db::tests::open(&self.databases, NAMESPACE, SHARD, key_sorting).await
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
        oxia_db::tests::apply(&mut db, entry, None).await.unwrap();
        db.close().await.unwrap();
    }

    pub(in crate::leader) async fn append_writes(&self, offsets: std::ops::Range<i64>) {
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
    pub(in crate::leader) async fn append(&self, entry: &LogEntry) {
        let wal = self.open_wal(NAMESPACE).await;
        if wal.next_offset() < entry.offset as u64 {
            wal.reset(entry.offset as u64, 0).await.unwrap();
        }
        append(&wal, entry).await.unwrap();
        wal.close().await.unwrap();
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
        let wal_dir = Rc::new(TempDir::new("leader"));
        Env {
            databases: databases(fs.clone(), runtime.clone(), "data"),
            fs,
            wal: log_config(&wal_dir.0),
            log_buffer: log_buffer(),
            wal_dir,
            runtime,
            rpc: Rc::default(),
        }
    }
}

impl Env {
    pub(super) async fn try_open(&self) -> Result<Rc<Lc>, ShardError> {
        let lc = self.shard();
        lc.open(NAMESPACE, Some(Encoder::Hierarchical)).await?;
        Ok(lc)
    }

    /// The environment with segments of `segment_size` in its logs: small
    /// ones for a test that fills one, which the log trims once applied.
    pub(in crate::leader) fn with_segment_size(self, segment_size: u64) -> Env {
        Env {
            wal: log_config_with(&self.wal_dir.0, segment_size),
            ..self
        }
    }

    pub(crate) fn cold(&self) -> Env {
        Env {
            databases: databases(self.fs.clone(), self.runtime.clone(), "data"),
            fs: self.fs.clone(),
            wal: log_config(&self.wal_dir.0),
            log_buffer: self.log_buffer.clone(),
            wal_dir: Rc::clone(&self.wal_dir),
            runtime: self.runtime.clone(),
            rpc: Rc::clone(&self.rpc),
        }
    }

    pub(in crate::leader) async fn failing_at<T>(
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

pub(in crate::leader) fn for_each_failing_op(mut test: impl FnMut(u64) -> bool) {
    let mut n = 1;
    while test(n) {
        n += 1;
    }
}
