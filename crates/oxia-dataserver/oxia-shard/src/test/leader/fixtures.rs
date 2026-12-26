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

use fanwal::{Buffer, Log as Wal};
use oxia_async::CancellationToken;
use oxia_db::tests::{put, puts, write_entry};
use oxia_db::{Factory, INVALID_OFFSET};
use oxia_key::compare::Encoder;
use oxia_proto::replication::LogEntry;
use oxia_rt::Runtime;
use roble::sim::SimFs;

use crate::files::Files;
use crate::log::tests::{
    TempDir, append, databases, log_buffer, log_config, log_config_with, open_log,
};
use crate::rpc::tests::FakeReplicationRpc;
use crate::shard::ShardEnv;
use crate::{DirectorConfig, LogConfig};

pub(crate) const NAMESPACE: &str = "default";

pub(crate) const SHARD: i64 = 1;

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

    /// The files of the shard, for a test of a role that no shard runs.
    pub(in crate::leader) async fn open_files(&self) -> Files<SimFs, FakeReplicationRpc> {
        let (config, ctx) = (Rc::new(self.config()), CancellationToken::new());
        let env = ShardEnv::new(NAMESPACE, SHARD, config, ctx, Rc::default());
        let opened = Files::open(Rc::new(env), Some(Encoder::Hierarchical)).await;
        opened.unwrap()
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
    /// The environment with segments of `segment_size` in its logs: small
    /// ones for a test that fills one, which the log trims once applied.
    pub(in crate::leader) fn with_segment_size(self, segment_size: u64) -> Env {
        Env {
            wal: log_config_with(&self.wal_dir.0, segment_size),
            ..self
        }
    }
}
