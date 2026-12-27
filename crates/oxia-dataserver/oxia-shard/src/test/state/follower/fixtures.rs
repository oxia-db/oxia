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

use oxia_proto::replication::LogEntry;

use std::rc::Rc;

use oxia_key::compare::Encoder;
use roble::Fs;

use crate::director::tests::closing_well;
use crate::error::ShardError;
use crate::log::tests::{TempDir as WalDir, append_all, databases, log_buffer, log_config_with};
use crate::replication::tests::FakeReplicationProvider;
use crate::tests::new_shard;
use crate::{
    DirectorConfig, FencedHead, LogConfig, NewTermConfig, Shard, ShardControl, ShardStatus,
};
use fanwal::Buffer;
use oxia_db::kvstore::tests::{DirFs, FaultFs, TempDir};
use oxia_db::tests::{get, get_value, put, puts, write_entry};
use oxia_db::{Db, Factory};

pub(super) const NAMESPACE: &str = "default";
pub(super) const SHARD: i64 = 0;

pub(super) type Fc<F = DirFs> = Shard<F, FakeReplicationProvider>;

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

    /// The shard, which no call opened yet.
    pub(super) fn shard(&self) -> Fc<F> {
        self.shard_in(NAMESPACE)
    }

    pub(super) fn shard_in(&self, namespace: &str) -> Fc<F> {
        let config = config(&self.databases, &self.wal, &self.log_buffer);
        new_shard(SHARD, namespace, config)
    }

    pub(super) async fn open_db(&self) -> Db<F> {
        open_db(&self.databases).await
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

pub(super) fn entry(term: i64, offset: i64) -> LogEntry {
    let mut entry = write_entry(offset, puts(vec![put("a", offset.to_string())]));
    entry.term = term;
    entry
}

pub(super) async fn append<F: Fs + 'static>(fc: &Fc<F>, term: i64, offsets: std::ops::Range<i64>) {
    append_all(&fc.wal().await, offsets.map(|offset| entry(term, offset))).await;
}

/// Applies `entry` to `db`, at any offset, as a snapshot can bring it.
pub(super) async fn apply<F: Fs>(db: &mut Db<F>, entry: &LogEntry) {
    oxia_db::tests::apply(db, entry, None).await.unwrap();
}

async fn open_db<F: Fs>(databases: &Factory<F>) -> Db<F> {
    oxia_db::tests::open(databases, NAMESPACE, SHARD, Some(Encoder::Hierarchical)).await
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

pub(super) async fn get_status<F: Fs + 'static>(fc: &Fc<F>) -> Result<ShardStatus, ShardError> {
    fc.get_status().await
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

impl Env<DirFs> {
    pub(super) fn sim() -> Self {
        Env::new(DirFs::default(), Path::new(""))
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
    }
}
