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

//! The director of a slot that the tests run on.

use std::path::Path;
use std::rc::Rc;

use oxia_rt::Runtime;
use roble::Fs;
use roble::sim::SimFs;

use crate::log::tests::{TempDir, databases, log_buffer, log_config};
use crate::rpc::{ReplicationRpc, ReplicationRpcProvider};
use crate::{Director, DirectorConfig, ShardDirector, ShardHandle};

pub const NAMESPACE: &str = "default";

pub const INVALID_NAMESPACE: &str = "../invalid";

pub type Sd = ShardHandle<SimFs, ReplicationRpcProvider>;

pub struct Env {
    pub fs: SimFs,
    /// The directory of the logs, on the disk.
    pub wal_dir: TempDir,
    pub director: Rc<Director<SimFs, ReplicationRpcProvider>>,
}

impl Env {
    /// The shard `id` of the slot: a new one each time, as after the last one was deleted.
    pub fn shard(&self, id: i64) -> Rc<Sd> {
        self.director.remove(id);
        self.director.get_or_create(id).unwrap()
    }
}

/// Runs `test` on compio, on the director of a slot.
pub fn simulate(test: impl AsyncFn(Env) + Sync) {
    let test = &test;
    oxia_db::tests::logged_test(|runtime| async move { test(Env::new(runtime)).await });
}

/// Runs `test` once on compio, for a test that keeps what it finds across runs.
pub fn simulate_once(test: impl AsyncFnOnce(Env)) {
    oxia_db::tests::logged(|| {
        oxia_rt::Runtime::block_on_compio(async move |runtime| test(Env::new(runtime)).await)
            .expect("compio starts")
    });
}

impl Env {
    /// The director of a slot, on a new simulated filesystem.
    pub fn new(runtime: Runtime) -> Self {
        let fs = SimFs::new();
        let wal_dir = TempDir::new("director");
        let director = new_director(fs.clone(), runtime, Path::new(""), &wal_dir.0);
        Env {
            fs,
            wal_dir,
            director,
        }
    }
}

/// The director of a slot, whose databases are in `dir` of `fs`, and logs in
/// `wal_dir` on the disk.
pub fn new_director<F: Fs>(
    fs: F,
    runtime: Runtime,
    dir: &Path,
    wal_dir: &Path,
) -> Rc<Director<F, ReplicationRpcProvider>> {
    Rc::new(Director::new(DirectorConfig {
        databases: databases(fs, runtime.clone(), dir.join("data")),
        runtime,
        log_config: log_config(wal_dir),
        log_buffer: log_buffer(),
        rpc: ReplicationRpcProvider::new(None, String::new),
    }))
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Director<F, R> {
    pub fn runtime(&self) -> &Runtime {
        &self.config.runtime
    }
}
