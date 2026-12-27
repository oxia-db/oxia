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

//! The files that the tests of a shard's parts run on. Those of the roles have what becomes of them.

use std::path::Path;

use oxia_async::CancellationToken;
use oxia_db::Factory;
use roble::sim::SimFs;

use super::*;
use crate::log::tests::{NAMESPACE, SEGMENT_SIZE, databases, log_buffer, log_config_with};
use crate::replication::tests::FakeReplicationProvider;
use crate::{DirectorConfig, LeaderCount, LogConfig};

/// The files of `shard` in term 1, which no role has yet: a log in `log_config`, and a new database
/// on `fs`. The member calls the others through `replication_provider`.
pub(crate) async fn open_files(
    fs: SimFs,
    log_config: LogConfig,
    replication_provider: Rc<FakeReplicationProvider>,
    shard: i64,
) -> Files<SimFs, FakeReplicationProvider> {
    let databases = databases(fs, "data");
    open_on(databases, log_config, replication_provider, shard).await
}

/// As [`open_files`], with a database of `databases`.
pub(crate) async fn open_on(
    databases: Rc<Factory<SimFs>>,
    log_config: LogConfig,
    replication_provider: Rc<FakeReplicationProvider>,
    shard: i64,
) -> Files<SimFs, FakeReplicationProvider> {
    let config = DirectorConfig {
        databases,
        log_config,
        log_buffer: log_buffer(),
        replication_provider,
        checksum_interval: None,
        leaders: LeaderCount::default(),
    };
    let ctx = CancellationToken::new();
    let env = ShardEnv::new(ctx, NAMESPACE, shard, Rc::new(config), Rc::default());
    let opened = Files::open(Rc::new(env), Some(Encoder::Hierarchical)).await;
    let mut files = opened.unwrap();
    files.replica.set_term(1, None).await.unwrap();
    files
}

/// The files of `shard` in term 1, with the log in `dir`.
pub(crate) async fn open_in(dir: &Path, shard: i64) -> Files<SimFs, FakeReplicationProvider> {
    let log_config = log_config_with(dir, SEGMENT_SIZE);
    open_files(SimFs::new(), log_config, Rc::default(), shard).await
}
