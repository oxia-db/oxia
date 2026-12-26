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

//! The files that the tests of a shard's parts run on.

use std::path::Path;

use oxia_async::CancellationToken;
use oxia_db::Factory;
use oxia_rt::Runtime;
use roble::sim::SimFs;

use super::*;
use crate::log::tests::{
    NAMESPACE, SEGMENT_SIZE, databases, log_buffer, log_config_with, run, shard_dir,
};
use crate::rpc::tests::FakeReplicationRpc;
use crate::{DirectorConfig, LogConfig};

/// Files whose log can't open close the database that they opened.
#[test]
fn test_files_open_closes_the_database_when_the_log_cant_open() {
    run("no-log", async |runtime: Runtime, dir| {
        // A file where the directory of the shard's log goes
        std::fs::create_dir_all(dir.join(NAMESPACE)).unwrap();
        std::fs::write(shard_dir(&dir, 0), b"").unwrap();
        let databases = databases(SimFs::new(), runtime.clone(), "data");
        let log_config = log_config_with(&dir, SEGMENT_SIZE);
        let env = env(Rc::clone(&databases), runtime, log_config, Rc::default(), 0);
        let error = Files::open(env, None).await.err().unwrap();
        assert!(matches!(error, ShardError::Log(_)), "{error}");
        // The database is closed: it opens again
        let db = databases.open(NAMESPACE, 0, None).await.unwrap();
        db.close().await.unwrap();
    });
}

/// The files of `shard` in term 1, which no role has yet: a log in `log_config`, and a new database
/// on `fs`. The member calls the others through `rpc`.
pub(crate) async fn open_files(
    runtime: Runtime,
    fs: SimFs,
    log_config: LogConfig,
    rpc: Rc<FakeReplicationRpc>,
    shard: i64,
) -> Files<SimFs, FakeReplicationRpc> {
    let databases = databases(fs, runtime.clone(), "data");
    open_on(databases, runtime, log_config, rpc, shard).await
}

/// As [`open_files`], with a database of `databases`.
pub(crate) async fn open_on(
    databases: Rc<Factory<SimFs>>,
    runtime: Runtime,
    log_config: LogConfig,
    rpc: Rc<FakeReplicationRpc>,
    shard: i64,
) -> Files<SimFs, FakeReplicationRpc> {
    let env = env(databases, runtime, log_config, rpc, shard);
    let opened = Files::open(env, Some(Encoder::Hierarchical)).await;
    let mut files = opened.unwrap();
    files.replica.set_term(1, None).await.unwrap();
    files
}

fn env(
    databases: Rc<Factory<SimFs>>,
    runtime: Runtime,
    log_config: LogConfig,
    rpc: Rc<FakeReplicationRpc>,
    shard: i64,
) -> Rc<ShardEnv<SimFs, FakeReplicationRpc>> {
    let config = DirectorConfig {
        databases,
        runtime,
        log_config,
        log_buffer: log_buffer(),
        rpc,
    };
    let ctx = CancellationToken::new();
    let env = ShardEnv::new(NAMESPACE, shard, Rc::new(config), ctx, Rc::default());
    Rc::new(env)
}

/// The files of `shard` in term 1, with the log in `dir`.
pub(crate) async fn open_in(
    runtime: Runtime,
    dir: &Path,
    shard: i64,
) -> Files<SimFs, FakeReplicationRpc> {
    let log_config = log_config_with(dir, SEGMENT_SIZE);
    open_files(runtime, SimFs::new(), log_config, Rc::default(), shard).await
}
