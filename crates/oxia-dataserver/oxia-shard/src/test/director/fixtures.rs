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

//! The director of a slot that the tests run on, and what fills its shards.

use std::future::pending;
use std::path::Path;
use std::rc::Rc;

use buffa::Message;
use oxia_db::tests::{put, puts, write_entry};
use oxia_db::{Factory, INVALID_OFFSET};
use oxia_key::compare::Encoder;
use oxia_proto::replication::Append;
use oxia_rt::Runtime;
use roble::Fs;
use roble::sim::SimFs;

use crate::replica::tests::{TempDir, databases, log_buffer, log_config};
use crate::rpc::{LocalClient, ReplicationRpc, ReplicationRpcProvider};
use crate::{Director, DirectorConfig, Leadership, NewTermConfig, Shard, ShardDirector};

pub const NAMESPACE: &str = "default";

pub const INVALID_NAMESPACE: &str = "../invalid";

/// Has `sd` follow the leader of term 1, with an entry in its log.
pub(crate) async fn follow_with_entry(env: &Env, sd: &Rc<Sd>) {
    sd.new_term(NAMESPACE, 1, None).await.unwrap();
    sd.truncate(NAMESPACE, 1, INVALID_OFFSET).await.unwrap();
    let (client, requests, replies) = LocalClient::open(1);
    let replicating = {
        let sd = Rc::clone(sd);
        env.director.runtime().spawn(async move {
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
    let config = NewTermConfig {
        key_sorting,
        notifications_enabled: true,
        ..NewTermConfig::default()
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
    pub wal_dir: TempDir,
    pub director: Rc<Director<SimFs, ReplicationRpcProvider>>,
}

impl Env {
    /// The shard `id` of the slot: a new one each time, as after the last one was deleted.
    pub fn shard(&self, id: i64) -> Rc<Sd> {
        self.director.remove(id);
        self.director.create(id).unwrap()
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
        checksum_interval: None,
    }))
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Director<F, R> {
    pub fn runtime(&self) -> &Runtime {
        &self.config.runtime
    }

    pub fn databases(&self) -> &Factory<F> {
        &self.config.databases
    }

    /// What the leaders call their followers through.
    pub fn rpc(&self) -> &R {
        &self.config.rpc
    }
}
