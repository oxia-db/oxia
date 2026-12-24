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

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::pending;
use std::path::Path;
use std::rc::Rc;

use crate::wal::INVALID_OFFSET;
use buffa::{Message, MessageView};
use oxia_db::kvstore;
use oxia_db::kvstore::{FactoryOptions, StoreEnv};
use oxia_db::tests::{put, puts};
use oxia_dsapi::stream::LocalClient;
use oxia_key::compare::Encoder;
use oxia_proto::replication::{Append, EntryId, TruncateRequest, TruncateRequestView};
use oxia_rt::Runtime;
use roble::Fs;
use roble::sim::SimFs;

use crate::controller::follow::follower_controller::FollowerController;
use crate::controller::shard_director::LeaderLookup;
use crate::controller::shard_director::shard_controller::ShardController;
use crate::controller::shard_director::shard_director::ShardDirector;
use crate::controller::statemachine::tests::write_entry;
use crate::controller::term::{Leadership, TermConfig};
use crate::rpc::rpc_provider::ReplicationRpcProvider;

pub const NAMESPACE: &str = "default";

pub(super) const INVALID_NAMESPACE: &str = "../invalid";

/// The director of `shard`, whose leader leads `term` alone, with the store
/// of `key_sorting`.
pub(super) async fn follow_with_entry(sd: &Sd) -> Rc<FollowerController<SimFs>> {
    let follower = sd.get_or_create_follower(NAMESPACE, 1, None).await.unwrap();
    follower.new_term(1, None).await.unwrap();
    let truncate = TruncateRequest {
        shard: 1,
        term: 1,
        head_entry_id: EntryId {
            term: 1,
            offset: INVALID_OFFSET,
            ..EntryId::default()
        }
        .into(),
        ..TruncateRequest::default()
    }
    .encode_to_vec();
    let truncate = TruncateRequestView::decode_view(&truncate).unwrap();
    follower.truncate(&truncate).await.unwrap();
    let (client, requests, replies) = LocalClient::open(1);
    let replicating = {
        let follower = Rc::clone(&follower);
        sd.runtime()
            .spawn(async move { follower.append_entries(requests, replies, 1).await })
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
    follower
}

pub(super) async fn lead(env: &Env, shard: i64, term: i64, key_sorting: Option<Encoder>) -> Rc<Sd> {
    let sd = env.shard(shard);
    let config = TermConfig {
        key_sorting,
        notifications_enabled: true,
        ..TermConfig::default()
    };
    let leader = sd
        .get_or_create_leader(NAMESPACE, config.key_sorting)
        .await
        .unwrap();
    leader.new_term(term, Some(&config)).await.unwrap();
    let leadership = Leadership {
        term,
        replication_factor: 1,
        ..Leadership::default()
    };
    leader.become_leader(&leadership, pending()).await.unwrap();
    sd
}

pub type Sd = ShardController<SimFs, ReplicationRpcProvider>;

pub struct Env {
    pub fs: SimFs,
    /// The directory of the logs, on the disk.
    pub wal_dir: crate::wal::tests::TempDir,
    pub director: Rc<ShardDirector<SimFs, ReplicationRpcProvider>>,
    pub assignments: Rc<Leaders>,
}

impl Env {
    /// The director of `shard`, which the core runs: a new one each time, as
    /// after the last one was deleted.
    pub fn shard(&self, shard: i64) -> Rc<Sd> {
        self.director.remove(shard);
        self.director.get_or_create(shard).unwrap()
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
        let assignments = Rc::new(Leaders::default());
        let wal_dir = crate::wal::tests::TempDir::new("director");
        let director = new_director(
            fs.clone(),
            runtime,
            Path::new(""),
            &wal_dir.0,
            assignments.clone(),
        );
        Env {
            fs,
            wal_dir,
            director,
            assignments,
        }
    }
}

/// The director of a core, whose stores are in `dir` of `fs`, and logs in
/// `wal_dir` on the disk.
pub(super) fn new_director<F: Fs + Clone + 'static>(
    fs: F,
    runtime: Runtime,
    dir: &Path,
    wal_dir: &Path,
    assignments: Rc<Leaders>,
) -> Rc<ShardDirector<F, ReplicationRpcProvider>> {
    let kv = Rc::new(kvstore::Factory::new(
        StoreEnv::new(fs.clone(), runtime.clone()),
        FactoryOptions {
            data_dir: dir.join("data"),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        },
    ));
    let wal = crate::wal::tests::wal_options(wal_dir);
    let rpc = ReplicationRpcProvider::new(None, String::new);
    ShardDirector::new(
        runtime,
        kv,
        wal,
        crate::wal::tests::wal_buffer(),
        rpc,
        assignments,
    )
}

/// The leaders that the clients are told of, which a test sets.
#[derive(Debug, Default)]
pub struct Leaders(RefCell<HashMap<i64, Vec<u8>>>);

impl Leaders {
    /// Names `leader` the leader of `shard`.
    pub fn set(&self, shard: i64, leader: &[u8]) {
        self.0.borrow_mut().insert(shard, leader.to_vec());
    }
}

impl LeaderLookup for Leaders {
    fn leader(&self, shard: i64) -> Option<Vec<u8>> {
        self.0.borrow().get(&shard).cloned()
    }
}
