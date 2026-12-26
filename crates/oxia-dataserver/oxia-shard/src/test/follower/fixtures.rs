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

use std::rc::Rc;

use oxia_key::compare::Encoder;
use oxia_rt::Runtime;
use roble::Fs;

use crate::log::tests::{TempDir as WalDir, databases, log_buffer, log_config_with};
use crate::rpc::tests::FakeReplicationRpc;
use crate::{Director, DirectorConfig, LogConfig, Shard, ShardDirector, ShardHandle};
use fanwal::Buffer;
use oxia_db::kvstore::tests::DirFs;
use oxia_db::tests::logged_test;
use oxia_db::{Db, Factory};

pub(super) const NAMESPACE: &str = "default";
pub(super) const SHARD: i64 = 0;

pub(super) type Fc<F = DirFs> = ShardHandle<F, FakeReplicationRpc>;

pub(super) struct Env<F: Fs = DirFs> {
    pub(super) databases: Rc<Factory<F>>,
    pub(super) wal: LogConfig,
    pub(super) log_buffer: Buffer,
    /// The directory of the logs, on the disk: fanwal writes no other.
    pub(super) wal_dir: Rc<WalDir>,
    pub(super) runtime: Runtime,
    pub(super) fs: F,
}

impl<F: Fs + 'static> Env<F> {
    pub(super) fn new(fs: F, runtime: Runtime, base_dir: &Path) -> Self {
        let wal_dir = Rc::new(WalDir::new("follower"));
        Env {
            databases: databases(fs.clone(), runtime.clone(), base_dir.join("data")),
            wal: log_config_with(&wal_dir.0, 128 * 1024),
            log_buffer: log_buffer(),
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
        let config = config(&self.runtime, &self.databases, &self.wal, &self.log_buffer);
        Director::new(config).get_or_create(SHARD).unwrap()
    }

    pub(super) async fn open_db(&self) -> Db<F> {
        open_db(&self.databases).await
    }
}

/// Runs `test` on compio, with an environment on [`DirFs`].
pub(super) fn simulate(test: impl AsyncFn(Env) + Clone + Sync + 'static) {
    logged_test(move |runtime| {
        let test = test.clone();
        async move { test(Env::sim(runtime)).await }
    });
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

async fn open_db<F: Fs>(databases: &Factory<F>) -> Db<F> {
    oxia_db::tests::open(databases, NAMESPACE, SHARD, Some(Encoder::Hierarchical)).await
}

impl Env<DirFs> {
    pub(super) fn sim(runtime: Runtime) -> Self {
        Env::new(DirFs::default(), runtime, Path::new(""))
    }
}

/// The configuration of the director of the shard.
fn config<F: Fs + 'static>(
    runtime: &Runtime,
    databases: &Rc<Factory<F>>,
    wal: &LogConfig,
    log_buffer: &Buffer,
) -> DirectorConfig<F, FakeReplicationRpc> {
    DirectorConfig {
        runtime: runtime.clone(),
        databases: Rc::clone(databases),
        log_config: wal.clone(),
        log_buffer: log_buffer.clone(),
        rpc: Rc::default(),
    }
}
