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

//! The director of a core that the tests run on, and what fills its shards.

use oxia_db::INVALID_OFFSET;
use std::future::pending;
use std::path::Path;
use std::rc::Rc;

use crate::stream::LocalClient;
use buffa::Message;
use oxia_db::kvstore;
use oxia_db::kvstore::{FactoryOptions, StoreEnv};
use oxia_db::tests::{put, puts};
use oxia_key::compare::Encoder;
use oxia_proto::replication::Append;
use oxia_rt::Runtime;
use roble::Fs;
use roble::sim::SimFs;

use crate::rpc::{ReplicationRpc, ReplicationRpcProvider};
use crate::sm::tests::write_entry;
use crate::{Director, DirectorConfig, Leadership, Shard, ShardDirector, TermConfig};

pub const NAMESPACE: &str = "default";

pub const INVALID_NAMESPACE: &str = "../invalid";

/// Has `sd` follow the leader of term 1, with an entry in its log.
pub(crate) async fn follow_with_entry(sd: &Rc<Sd>) {
    sd.new_term(NAMESPACE, 1, None).await.unwrap();
    sd.truncate(NAMESPACE, 1, INVALID_OFFSET).await.unwrap();
    let (client, requests, replies) = LocalClient::open(1);
    let replicating = {
        let sd = Rc::clone(sd);
        let runtime = sd.runtime().clone();
        runtime.spawn(async move {
            let ended = sd.append_entries(NAMESPACE, 1, None, requests, replies);
            ended.await
        })
    };
    let mut entry = write_entry(0, puts(vec![put("k", "v")]));
    entry.term = 1;
    let append = Append {
        term: 1,
        entry: entry.into(),
        commit_offset: INVALID_OFFSET,
        ..Append::default()
    };
    client.send(append.encode_to_vec()).await;
    assert!(client.next().await.is_some());
    drop(client);
    let _ = replicating.await;
}

/// The shard `id`, a new one, which leads `term` alone, with the store of `key_sorting`.
pub(crate) async fn lead(env: &Env, id: i64, term: i64, key_sorting: Option<Encoder>) -> Rc<Sd> {
    let sd = env.shard(id);
    let config = TermConfig {
        key_sorting,
        notifications_enabled: true,
        ..TermConfig::default()
    };
    let fenced = sd.new_term(NAMESPACE, term, Some(&config)).await;
    fenced.unwrap();
    let leadership = Leadership {
        term,
        replication_factor: 1,
        ..Leadership::default()
    };
    let led = sd.become_leader(NAMESPACE, &leadership, pending());
    led.await.unwrap();
    sd
}

pub type Sd = Shard<SimFs, ReplicationRpcProvider>;

pub struct Env {
    pub fs: SimFs,
    /// The directory of the logs, on the disk.
    pub wal_dir: crate::replica::storage::tests::TempDir,
    pub director: Rc<Director<SimFs, ReplicationRpcProvider>>,
}

impl Env {
    /// The shard `id` of the core: a new one each time, as after the last one was deleted.
    pub fn shard(&self, id: i64) -> Rc<Sd> {
        self.director.remove(id);
        self.director.create(id).unwrap()
    }
}

/// Runs `test` on compio, on the director
/// of a core.
pub fn simulate(test: impl AsyncFn(Env) + Sync) {
    let test = &test;
    oxia_db::tests::logged_test(|runtime| async move { test(Env::new(runtime)).await });
}

/// Runs `test` once on compio, for a test
/// that keeps what it finds across runs.
pub fn simulate_once(test: impl AsyncFnOnce(Env)) {
    oxia_db::tests::logged(|| {
        oxia_rt::Runtime::block_on_compio(async move |runtime| test(Env::new(runtime)).await)
            .expect("compio starts")
    });
}

impl Env {
    /// The director of a core, on a new simulated filesystem.
    pub fn new(runtime: Runtime) -> Self {
        let fs = SimFs::new();
        let wal_dir = crate::replica::storage::tests::TempDir::new("director");
        let director = new_director(fs.clone(), runtime, Path::new(""), &wal_dir.0);
        Env {
            fs,
            wal_dir,
            director,
        }
    }
}

/// The director of a core, whose stores are in `dir` of `fs`, and logs in
/// `wal_dir` on the disk.
pub fn new_director<F: Fs + Clone + 'static>(
    fs: F,
    runtime: Runtime,
    dir: &Path,
    wal_dir: &Path,
) -> Rc<Director<F, ReplicationRpcProvider>> {
    let kv = Rc::new(kvstore::Factory::new(
        StoreEnv::new(fs.clone(), runtime.clone()),
        FactoryOptions {
            data_dir: dir.join("data"),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        },
    ));
    let wal = crate::replica::storage::tests::wal_options(wal_dir);
    let rpc = ReplicationRpcProvider::new(None, String::new);
    Rc::new(Director::new(DirectorConfig {
        runtime,
        kv_factory: kv,
        wal_options: wal,
        wal_buffer: crate::replica::storage::tests::wal_buffer(),
        rpc,
        checksum_interval: None,
    }))
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Director<F, R> {
    /// What the leaders call their followers through.
    pub fn rpc(&self) -> &R {
        &self.config.rpc
    }
}
