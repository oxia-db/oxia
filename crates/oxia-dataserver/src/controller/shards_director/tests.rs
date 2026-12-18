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

use buffa::{Message, MessageView};
use oxia_proto::replication::{
    BecomeLeaderRequest, BecomeLeaderRequestView, NewTermRequest, NewTermRequestView,
};
use oxia_runtime::Simulation;
use roble::sim::SimFs;

use super::*;
use crate::db::kvstore::{FactoryOptions, StoreEnv};
use crate::db::read_checkpoint;
use crate::db::tests::{put, puts};
use crate::router::inbox::inbox;
use crate::router::shards::Shards;
use crate::router::stream::CoreId;
use crate::router::table::Update;
use crate::rpc::rpc_provider::ReplicationRpcProvider;
use crate::wal::INVALID_OFFSET;

const NAMESPACE: &str = "default";

#[test]
fn test_shards_director_routes_checkpoint_and_commit_offset_to_the_hosting_controller() {
    simulate(async |env| {
        // A shard led here, with two entries
        let led = env.shard(1);
        let leader = led.get_or_create_leader(NAMESPACE, None).await.unwrap();
        let request = NewTermRequest {
            shard: 1,
            term: 1,
            ..NewTermRequest::default()
        };
        let bytes = request.encode_to_vec();
        let view = NewTermRequestView::decode_view(&bytes).unwrap();
        leader.new_term(&view).await.unwrap();
        let request = BecomeLeaderRequest {
            shard: 1,
            term: 1,
            replication_factor: 1,
            ..BecomeLeaderRequest::default()
        };
        let bytes = request.encode_to_vec();
        let view = BecomeLeaderRequestView::decode_view(&bytes).unwrap();
        leader.become_leader(&view).await.unwrap();
        for key in ["a", "b"] {
            leader.write(puts(vec![put(key, "v")])).await.unwrap();
        }
        assert_eq!(led.commit_offset().unwrap(), 1);
        let checkpoint = led.checkpoint().await.unwrap();
        let read = read_checkpoint(env.kv.env(), checkpoint.snapshot.base_path()).await;
        assert_eq!(read.unwrap().0, 1);
        checkpoint.snapshot.close().await.unwrap();
        let dir = led
            .with_database(checkpoint.generation, async |dir: &Path| dir.to_owned())
            .await
            .unwrap();
        assert_eq!(dir, env.kv.database_dir(NAMESPACE, 1));

        // A shard followed here, with no entry yet
        let followed = env.shard(2);
        let follower = followed
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap();
        let request = NewTermRequest {
            shard: 2,
            term: 1,
            ..NewTermRequest::default()
        };
        let bytes = request.encode_to_vec();
        let view = NewTermRequestView::decode_view(&bytes).unwrap();
        follower.new_term(&view).await.unwrap();
        assert_eq!(followed.commit_offset().unwrap(), INVALID_OFFSET);
        let checkpoint = followed.checkpoint().await.unwrap();
        checkpoint.snapshot.close().await.unwrap();
        followed
            .with_database(checkpoint.generation, async |_: &Path| {})
            .await
            .unwrap();

        // A shard not hosted here
        let absent = env.shard(3);
        let err = absent.commit_offset().unwrap_err();
        assert!(matches!(err, DirectorError::NotMember), "{err}");
        let err = absent.checkpoint().await.unwrap_err();
        assert!(matches!(err, DirectorError::NotMember), "{err}");
        let err = absent
            .with_database(0, async |_: &Path| {})
            .await
            .unwrap_err();
        assert!(matches!(err, DirectorError::NotMember), "{err}");
        assert_eq!(
            ProtocolError::from_status(&err.into()),
            Some(ProtocolError::NodeIsNotMember)
        );

        for shard in [led, followed, absent] {
            Shard::close(shard).await;
        }
    });
}

#[test]
fn test_shards_director_checkpoint_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        Shard::close(Rc::clone(&sd)).await;

        let err = sd.checkpoint().await.unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_commit_offset_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        Shard::close(Rc::clone(&sd)).await;

        let err = sd.commit_offset().unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_with_database_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        Shard::close(Rc::clone(&sd)).await;

        let err = sd
            .with_database(0, async |_: &Path| {
                panic!("the database of a closed director was used")
            })
            .await
            .unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
    });
}

pub(crate) type Sd = ShardDirector<SimFs, ReplicationRpcProvider>;

pub(crate) struct Env {
    pub(crate) kv: Rc<kvstore::Factory<SimFs>>,
    pub(crate) shards: Rc<Shards<Sd>>,
    pub(crate) assignments: Rc<ShardAssignmentsDispatcher>,
}

impl Env {
    /// The director of `shard`, which the core runs.
    pub(crate) fn shard(&self, shard: i64) -> Rc<Sd> {
        self.shards.take(Update::Added {
            shard,
            core: CoreId(1),
        });
        self.shards.running(shard).unwrap()
    }
}

pub(crate) fn simulate(test: impl AsyncFnOnce(Env)) {
    let simulation = Simulation::new(1);
    let runtime = simulation.runtime();
    let fs = SimFs::new();
    let kv = Rc::new(kvstore::Factory::new(
        StoreEnv::new(fs.clone(), runtime.clone()),
        FactoryOptions {
            data_dir: "data".into(),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        },
    ));
    let wal = wal::Factory::new(
        fs,
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: "wal".into(),
            ..wal::FactoryOptions::default()
        },
    );
    let assignments = Rc::new(ShardAssignmentsDispatcher::new());
    let rpc = ReplicationRpcProvider::new(runtime.clone(), None, String::new);
    let director = ShardsDirector::new(runtime, Rc::clone(&kv), wal, rpc, Rc::clone(&assignments));
    let (control, _inbox) = inbox();
    let shards = Shards::new(CoreId(1), control, move |shard, entry| {
        director.new_shard(shard, entry)
    });
    simulation.block_on(test(Env {
        kv,
        shards,
        assignments,
    }));
}
