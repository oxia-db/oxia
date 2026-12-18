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

use std::rc::Rc;

use http::HeaderMap;
use oxia_common::constant::{
    METADATA_SPLIT_HASH_RANGE_MAX, METADATA_SPLIT_HASH_RANGE_MIN,
    METADATA_SPLIT_PARENT_HASH_RANGE_MAX, METADATA_SPLIT_PARENT_HASH_RANGE_MIN,
};
use oxia_proto::replication::{
    AddFollowerRequest, BecomeLeaderRequest, EntryId, FreezeShardRequest, FreezeShardResponse,
    NewTermRequest, RemoveObserverRequest,
};
use oxia_runtime::{Runtime, Simulation};
use roble::sim::SimFs;

use super::*;
use crate::assignment::ShardAssignmentsDispatcher;
use crate::controller::shards_director::ShardsDirector;
use crate::db::kvstore::{self, FactoryOptions, StoreEnv};
use crate::router::inbox::{Inbox, ToCore, inbox};
use crate::router::method::{Port, find};
use crate::router::shards::Shards;
use crate::router::stream::{CallerEnd, CoreId, Open, Streams, ToCaller};
use crate::router::table::Update;
use crate::rpc::rpc_provider::ReplicationRpcProvider;
use crate::wal;

const NAMESPACE: &str = "default";
const REMOVE_OBSERVER: &str = "/replication.OxiaCoordination/RemoveObserver";
const FREEZE_SHARD: &str = "/replication.OxiaCoordination/FreezeShard";
const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";

#[test]
fn test_internal_remove_observer() {
    simulate(async |env| {
        let director = env.leader(1, 1).await;
        let leader = director.get_leader().unwrap();
        let add = AddFollowerRequest {
            shard: 1,
            term: 1,
            follower_name: b"observer:6649".to_vec(),
            follower_head_entry_id: EntryId {
                term: -1,
                offset: -1,
                ..EntryId::default()
            }
            .into(),
            observer: true,
            target_shard: Some(2),
            ..AddFollowerRequest::default()
        };
        let bytes = add.encode_to_vec();
        leader
            .add_follower(&AddFollowerRequestView::decode_view(&bytes).unwrap())
            .await
            .unwrap();

        let request = RemoveObserverRequest {
            shard: 1,
            term: 1,
            follower_name: b"observer:6649".to_vec(),
            target_shard: 2,
            ..RemoveObserverRequest::default()
        };
        let (response, status) = env.call(&director, REMOVE_OBSERVER, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert!(response.is_some());

        let request = RemoveObserverRequest {
            shard: 1,
            term: 2,
            ..RemoveObserverRequest::default()
        };
        let (_, status) = env.call(&director, REMOVE_OBSERVER, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );

        let not_leader = env.shard(3);
        let (_, status) = env.call(&not_leader, REMOVE_OBSERVER, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        leader.close().await.unwrap();
    });
}

#[test]
fn test_internal_freeze_shard_error() {
    simulate(async |env| {
        let director = env.leader(1, 1).await;
        let request = FreezeShardRequest {
            shard: 1,
            term: 2,
            frozen: true,
            ..FreezeShardRequest::default()
        };
        let (_, status) = env.call(&director, FREEZE_SHARD, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );

        let request = FreezeShardRequest {
            shard: 1,
            term: 1,
            frozen: true,
            ..FreezeShardRequest::default()
        };
        let (response, status) = env.call(&director, FREEZE_SHARD, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        let response = FreezeShardResponse::decode_from_slice(&response.unwrap()).unwrap();
        assert_eq!(response.head_offset, -1);
        director.get_leader().unwrap().close().await.unwrap();
    });
}

/// The split hash ranges of a replication stream that don't parse end it, as
/// the other headers of Go's `TestInternalReplicateInvalidMetadata` and
/// `TestInternalSendSnapshotInvalidMetadata`, which the router checks.
#[test]
fn test_internal_replication_invalid_split_metadata() {
    let cases: [(&str, Headers, &str); 2] = [
        (
            "invalid split hash range",
            &[
                (METADATA_SPLIT_HASH_RANGE_MIN, "200"),
                (METADATA_SPLIT_HASH_RANGE_MAX, "100"),
            ],
            "invalid split hash range",
        ),
        (
            "invalid split parent hash range",
            &[
                (METADATA_SPLIT_HASH_RANGE_MIN, "100"),
                (METADATA_SPLIT_HASH_RANGE_MAX, "200"),
                (METADATA_SPLIT_PARENT_HASH_RANGE_MIN, "300"),
                (METADATA_SPLIT_PARENT_HASH_RANGE_MAX, "0"),
            ],
            "invalid split parent hash range",
        ),
    ];
    for path in [REPLICATE, SEND_SNAPSHOT] {
        for (name, headers, message) in cases {
            simulate(async |env| {
                let director = env.shard(1);
                let (_, status) = env.stream(&director, path, headers).await;
                assert!(
                    status.message().contains(message),
                    "{path} {name}: {status}"
                );
                director.get_follower().unwrap().close().await.unwrap();
            });
        }
    }
}

#[test]
fn test_set_split_hash_range() {
    simulate(async |env| {
        let director = env.shard(1);
        let follower = director
            .get_or_create_follower(NAMESPACE, 2, None)
            .await
            .unwrap();
        let headers = [
            (METADATA_SPLIT_HASH_RANGE_MIN, "100"),
            (METADATA_SPLIT_HASH_RANGE_MAX, "200"),
            (METADATA_SPLIT_PARENT_HASH_RANGE_MIN, "0"),
            (METADATA_SPLIT_PARENT_HASH_RANGE_MAX, "300"),
        ];
        let (_caller, end) = env.open(&director, REPLICATE, &headers);
        set_split_hash_range(&follower, &end, 2).await.unwrap();
        let (range, parent) = follower.split_hash_ranges();
        assert_eq!(range.map(|r| (r.min, r.max)), Some((100, 200)));
        assert_eq!(parent.map(|r| (r.min, r.max)), Some((0, 300)));

        // Not a split child
        let other = env.shard(2);
        let follower = other
            .get_or_create_follower(NAMESPACE, 2, None)
            .await
            .unwrap();
        let (_caller, end) = env.open(&other, REPLICATE, &[]);
        set_split_hash_range(&follower, &end, 2).await.unwrap();
        assert_eq!(follower.split_hash_ranges(), (None, None));
        for director in [director, other] {
            director.get_follower().unwrap().close().await.unwrap();
        }
    });
}

/// The headers of a stream, besides the namespace.
type Headers = &'static [(&'static str, &'static str)];

type Sd = ShardDirector<SimFs, ReplicationRpcProvider>;

struct Env {
    runtime: Runtime,
    shards: Rc<Shards<Sd>>,
    streams: Rc<Streams>,
    _inbox: Inbox<ToCore>,
}

impl Env {
    /// The director of `shard`, which the core runs.
    fn shard(&self, shard: i64) -> Rc<Sd> {
        self.shards.take(Update::Added {
            shard,
            core: CoreId(0),
        });
        self.shards.running(shard).unwrap()
    }

    /// The director of `shard`, whose leader leads `term` alone.
    async fn leader(&self, shard: i64, term: i64) -> Rc<Sd> {
        let director = self.shard(shard);
        let leader = director
            .get_or_create_leader(NAMESPACE, None)
            .await
            .unwrap();
        let new_term = NewTermRequest {
            shard,
            term,
            ..NewTermRequest::default()
        };
        let bytes = new_term.encode_to_vec();
        leader
            .new_term(&NewTermRequestView::decode_view(&bytes).unwrap())
            .await
            .unwrap();
        let become_leader = BecomeLeaderRequest {
            shard,
            term,
            replication_factor: 1,
            ..BecomeLeaderRequest::default()
        };
        let bytes = become_leader.encode_to_vec();
        leader
            .become_leader(&BecomeLeaderRequestView::decode_view(&bytes).unwrap())
            .await
            .unwrap();
        director
    }

    /// Opens a stream of `path` to the shard of `director`, of term 1 in the
    /// default namespace, with `headers` too.
    fn open(
        &self,
        director: &Rc<Sd>,
        path: &str,
        headers: &[(&'static str, &str)],
    ) -> (CallerEnd, ShardEnd) {
        let mut metadata = HeaderMap::new();
        metadata.insert(METADATA_NAMESPACE, NAMESPACE.parse().unwrap());
        for (key, value) in headers {
            metadata.append(*key, value.parse().unwrap());
        }
        let head = Open {
            method: find(Port::Internal, path).unwrap(),
            shard: director.shard(),
            term: Some(1),
            metadata,
            deadline: None,
        };
        self.streams.open_here(head, None)
    }

    /// Serves a stream of [`Env::open`], which the client ends at once: the
    /// status it ends with.
    async fn stream(
        &self,
        director: &Rc<Sd>,
        path: &str,
        headers: &[(&'static str, &str)],
    ) -> (Option<Bytes>, Status) {
        let (caller, end) = self.open(director, path, headers);
        caller.half_close();
        let director = Rc::clone(director);
        let served = self
            .runtime
            .spawn(async move { serve(&director, end).await });
        let status = loop {
            if let ToCaller::Close(status) = caller.next().await {
                break status;
            }
        };
        served.await;
        (None, status)
    }

    /// Calls `path` of the shard of `director` with `request`: its response,
    /// if any, and the status it ends with.
    async fn call(
        &self,
        director: &Rc<Sd>,
        path: &str,
        request: &impl Message,
    ) -> (Option<Bytes>, Status) {
        let head = Open {
            method: find(Port::Internal, path).unwrap(),
            shard: director.shard(),
            term: None,
            metadata: HeaderMap::new(),
            deadline: None,
        };
        let request = Bytes::from(request.encode_to_vec());
        let (caller, end) = self.streams.open_here(head, Some(request));
        let director = Rc::clone(director);
        let served = self
            .runtime
            .spawn(async move { serve(&director, end).await });
        let mut response = None;
        let status = loop {
            match caller.next().await {
                ToCaller::Message(message) => response = Some(message),
                ToCaller::Close(status) => break status,
                ToCaller::NotHere(_) => panic!("the shard is here"),
            }
        };
        served.await;
        (response, status)
    }
}

fn simulate(test: impl AsyncFnOnce(Env)) {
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
    let rpc = ReplicationRpcProvider::new(runtime.clone(), None, String::new);
    let assignments = Rc::new(ShardAssignmentsDispatcher::new());
    let director = ShardsDirector::new(runtime.clone(), kv, wal, rpc, assignments);
    let (control, _control_inbox) = inbox();
    let shards = Shards::new(CoreId(0), control, move |shard, entry| {
        director.new_shard(shard, entry)
    });
    let (sender, core_inbox) = inbox();
    let streams = Streams::new(CoreId(0), vec![sender]);
    simulation.block_on(test(Env {
        runtime,
        shards,
        streams,
        _inbox: core_inbox,
    }));
}
