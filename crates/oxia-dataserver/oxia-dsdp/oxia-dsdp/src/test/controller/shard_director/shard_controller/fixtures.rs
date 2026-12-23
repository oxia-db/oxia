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

use buffa::{Message, MessageView};
use bytes::Bytes;
use http::HeaderMap;
use oxia_db::kvstore;
use oxia_db::kvstore::{FactoryOptions, StoreEnv};
use oxia_db::tests::{put, puts};
use oxia_key::compare::Encoder;
use oxia_proto::replication::{Append, EntryId, TruncateRequest, TruncateRequestView};
use oxia_rt::Runtime;
use oxia_stream::inbox::inbox;
use oxia_stream::method::{Port, find};
use oxia_stream::stream::{CoreId, Letter, Open, Streams, ToCaller};
use oxia_wal as wal;
use oxia_wal::INVALID_OFFSET;
use roble::Fs;
use roble::sim::SimFs;

use crate::controller::follow::follower_controller::FollowerController;
use crate::controller::shard_director::shard_controller::ShardController;
use crate::controller::shard_director::shard_director::ShardDirector;
use crate::controller::shard_director::{LeaderLookup, TableEntry};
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
    let (sender, _inbox) = inbox::<Letter>();
    let streams = Streams::new(CoreId(0), vec![sender]);
    let head = Open {
        method: find(Port::Internal, "/replication.OxiaLogReplication/Replicate").unwrap(),
        shard: 1,
        term: Some(1),
        metadata: HeaderMap::new(),
        deadline: None,
    };
    let (caller, end) = streams.open_here(head, None);
    let replicating = {
        let follower = Rc::clone(&follower);
        sd.runtime()
            .spawn(async move { follower.append_entries(end, 1).await })
    };
    let mut entry = write_entry(0, puts(vec![put("k", "v")]));
    entry.term = 1;
    let append = Append {
        term: 1,
        entry: entry.into(),
        commit_offset: INVALID_OFFSET,
        ..Append::default()
    };
    caller.credit().await;
    caller.send(Bytes::from(append.encode_to_vec()));
    assert!(matches!(caller.next().await, ToCaller::Message(_)));
    drop(caller);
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
    pub director: Rc<ShardDirector<SimFs, ReplicationRpcProvider>>,
    pub assignments: Rc<Leaders>,
}

impl Env {
    /// The director of `shard`, which the core runs.
    pub fn shard(&self, shard: i64) -> Rc<Sd> {
        Rc::new(self.director.new_shard(shard, Box::new(NoTable)))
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
        let director = new_director(fs.clone(), runtime, Path::new(""), assignments.clone());
        Env {
            fs,
            director,
            assignments,
        }
    }
}

/// The director of a core, whose stores and logs are in `dir` of `fs`.
pub(super) fn new_director<F: Fs + Clone + 'static>(
    fs: F,
    runtime: Runtime,
    dir: &Path,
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
    let wal = wal::Factory::new(
        fs,
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: dir.join("wal"),
            ..wal::FactoryOptions::default()
        },
    );
    let rpc = ReplicationRpcProvider::new(runtime.clone(), None, String::new);
    ShardDirector::new(runtime, kv, wal, rpc, assignments)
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

/// The entry of a shard that no table keeps.
#[derive(Debug)]
pub struct NoTable;

impl TableEntry for NoTable {
    fn leave(self: Box<Self>) {}
}
