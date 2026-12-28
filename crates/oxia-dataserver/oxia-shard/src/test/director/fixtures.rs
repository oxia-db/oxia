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

use crate::director::RoleCounts;
use std::path::Path;
use std::rc::Rc;

use buffa::Message;
use oxia_db::tests::{put, puts, write_entry};
use oxia_db::{Factory, INVALID_OFFSET};
use oxia_key::compare::Encoder;
use oxia_proto::replication::Append;
use oxia_rt::spawn;
use roble::Fs;
use roble::sim::SimFs;

use crate::log::tests::{TempDir, databases, log_buffer, log_config};
use crate::replication::{GrpcReplicationProvider, ReplicationProvider};
use crate::{
    Director, DirectorConfig, LeaderCount, Leadership, NewTermConfig, Shard, ShardControl,
    ShardDirector, ShardReplication,
};
use oxia_stream::LocalClient;

pub const NAMESPACE: &str = "default";

/// How many shards, from 0 on, the slot of [`new_director`] is assigned.
pub const ASSIGNED: i64 = 100;

pub const INVALID_NAMESPACE: &str = "../invalid";

/// Has `sd` follow the leader of term 1, with an entry in its log.
pub(crate) async fn follow_with_entry(sd: &Sd) {
    sd.new_term(Some(1), None).await.unwrap();
    sd.truncate(1, INVALID_OFFSET).await.unwrap();
    let (client, requests, replies) = LocalClient::open(1);
    let replicating = {
        let sd = sd.clone();
        spawn(async move {
            let ended = sd.append_until_end(1, None, requests, replies);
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
pub(crate) async fn lead(env: &Env, id: i64, term: i64, key_sorting: Option<Encoder>) -> Sd {
    let sd = env.shard(id);
    let config = NewTermConfig {
        key_sorting,
        notifications_enabled: true,
        ..NewTermConfig::default()
    };
    let fenced = sd.new_term(Some(term), Some(config)).await;
    fenced.unwrap();
    let leadership = Leadership {
        term,
        replication_factor: 1,
        ..Leadership::default()
    };
    sd.lead(leadership).await.unwrap();
    sd
}

pub type Sd = Shard<SimFs, GrpcReplicationProvider>;

pub struct Env {
    pub fs: SimFs,
    /// The directory of the logs, on the disk.
    pub wal_dir: TempDir,
    pub director: Rc<Director<SimFs, GrpcReplicationProvider>>,
}

impl Env {
    /// The shard `id` of the slot: a new one each time, as after the last one was deleted.
    pub fn shard(&self, id: i64) -> Sd {
        self.director.remove(id);
        self.director.assign(id);
        self.director.get_or_create(id, NAMESPACE).unwrap()
    }
}

/// Runs `test` on the director of a slot.
pub async fn simulate(test: impl AsyncFnOnce(Env)) {
    closing_well(async { test(Env::new()).await }).await;
}

/// Runs `test`, and checks that its shards closed their files without an error, which only the log
/// says. A test that has a close fail captures the logs itself, and nothing is checked.
pub(crate) async fn closing_well<T>(test: impl Future<Output = T>) -> T {
    let logs = oxia_db::tests::log_to_nowhere();
    let result = test.await;
    let failed = logs.map(|logs| logs.lines("Closed the shard with error"));
    assert!(failed.iter().flatten().next().is_none(), "{failed:#?}");
    result
}

impl Env {
    /// The director of a slot, on a new simulated filesystem.
    pub fn new() -> Self {
        let fs = SimFs::new();
        let wal_dir = TempDir::new("director");
        let director = new_director(fs.clone(), Path::new(""), &wal_dir.0);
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
    dir: &Path,
    wal_dir: &Path,
) -> Rc<Director<F, GrpcReplicationProvider>> {
    let config = DirectorConfig {
        databases: databases(fs, dir.join("data")),
        log_config: log_config(wal_dir),
        log_buffer: log_buffer(),
        replication_provider: GrpcReplicationProvider::new(None, String::new),
        checksum_interval: None,
    };
    let director = Director::new(config, LeaderCount::default());
    for id in 0..ASSIGNED {
        director.assign(id);
    }
    Rc::new(director)
}

impl RoleCounts {
    /// How many shards the slot says to lead.
    pub(crate) fn leaders(&self) -> usize {
        self.leaders.get()
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Director<F, R> {
    /// How many shards the slot says to lead.
    pub(crate) fn leaders(&self) -> usize {
        self.role_counts.leaders()
    }

    pub fn databases(&self) -> &Factory<F> {
        &self.config.databases
    }

    /// What the leaders call their followers through.
    pub fn replication_provider(&self) -> &R {
        &self.config.replication_provider
    }
}
