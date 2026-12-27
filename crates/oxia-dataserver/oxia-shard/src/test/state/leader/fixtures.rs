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
use oxia_db::tests::{CapturedLogs, put, puts, write_entry};
use oxia_db::{Factory, INVALID_OFFSET};
use oxia_key::compare::Encoder;
use oxia_proto::replication::LogEntry;
use roble::sim::SimFs;

use crate::log::tests::{
    TempDir, append, databases, log_buffer, log_config, log_config_with, open_log,
};
use crate::replication::tests::FakeReplicationProvider;
use crate::tests::files::Files;
use crate::tests::new_shard;
use crate::{DirectorConfig, LogConfig, Shard};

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

impl Env {
    pub(crate) fn config(&self) -> DirectorConfig<SimFs, FakeReplicationProvider> {
        DirectorConfig {
            databases: Rc::clone(&self.databases),
            log_config: self.wal.clone(),
            log_buffer: self.log_buffer.clone(),
            replication_provider: Rc::clone(&self.replication_provider),
            checksum_interval: self.checksum_interval,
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

    pub(in crate::state::leader) async fn append_writes(&self, offsets: std::ops::Range<i64>) {
        for offset in offsets {
            let request = puts(vec![put(format!("key-{offset}"), "v")]);
            self.append(&write_entry(offset, request)).await;
        }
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

    /// Opens the log of the shard of `namespace`, which starts at 0.
    pub(crate) async fn open_wal(&self, namespace: &str) -> Wal {
        let opened = open_log(&self.wal, namespace, SHARD, INVALID_OFFSET);
        opened.await.unwrap().wal().clone()
    }

    /// The environment with segments of `segment_size` in its logs: small
    /// ones for a test that fills one, which the log trims once applied.
    pub(in crate::state::leader) fn with_segment_size(self, segment_size: u64) -> Env {
        Env {
            wal: log_config_with(&self.wal_dir.0, segment_size),
            ..self
        }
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

    fn new() -> Self {
        let fs = SimFs::new();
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

pub(crate) async fn simulate<T>(test: impl AsyncFnOnce(Env) -> T) -> T {
    test(Env::new()).await
}

/// The lines that `body` logs about the shard, and about the sessions of its database, without
/// their time.
pub(crate) async fn capture_logs(body: impl Future<Output = ()>) -> Vec<String> {
    capture_logs_at(tracing::Level::INFO, body).await
}

pub(crate) async fn capture_logs_at(
    level: tracing::Level,
    body: impl Future<Output = ()>,
) -> Vec<String> {
    let logs = CapturedLogs::new(level);
    body.await;
    let mut lines = logs.lines(" oxia_");
    lines.retain(|line| line.contains(" oxia_shard::") || line.contains(" oxia_db::session::"));
    lines
}
