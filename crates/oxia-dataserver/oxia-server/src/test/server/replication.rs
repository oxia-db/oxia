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
use std::sync::{Mutex, mpsc};
use std::time::Duration;

use buffa::{Message, MessageView};
use oxia_config::DEFAULT_NAMESPACE;
use oxia_db::Db;
use oxia_db::kvstore::{self, GetBuf, StoreEnv};
use oxia_db::tests::put;
use oxia_key::compare::Encoder;
use oxia_key::hash::xxh332;
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, GetRequestView, GetResponse, Int32HashRange, ReadRequest, ReadResponse,
    Status as GetStatus, WriteRequest, WriteResponse,
};
use oxia_proto::replication::{
    AddFollowerRequest, AddFollowerResponse, BecomeLeaderRequest, BecomeLeaderResponse, EntryId,
    Feature, FreezeShardRequest, FreezeShardResponse, GetStatusRequest, GetStatusResponse,
    NewTermOptions, NewTermRequest, NewTermResponse, RemoveObserverRequest, RemoveObserverResponse,
};
use oxia_rpc::client::Client;
use oxia_rt::Runtime;
use oxia_shard::rpc::tests::FakeReplicationRpc;
use oxia_shard::wal::INVALID_OFFSET;
use roble::FileFs;

use super::fixtures::{
    BECOME_LEADER, DataDir, GET_STATUS, NEW_TERM, READ, WRITE, bind, bind_instance, call, connect,
    coordinate, get_metrics, new_term_request, open_db, open_log, options, ports, run, seed_shard,
    start, value,
};
use crate::{DataServer, Server, ServerConfig};

const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";
const FREEZE_SHARD: &str = "/replication.OxiaCoordination/FreezeShard";
const REMOVE_OBSERVER: &str = "/replication.OxiaCoordination/RemoveObserver";

/// The features that the terms of a split pin, and that its servers support.
const SPLIT_FEATURES: [Feature; 2] = [
    Feature::FEATURE_DB_CHECKSUM,
    Feature::FEATURE_SPLIT_DEFERRED_FILTER,
];

/// A leader whose log no longer starts at 0, as after a trimming, sends a
/// snapshot of its database through the real `SendSnapshot` path to a
/// follower that is empty, and to one behind the first entry of its log: the
/// follower installs it, gets the entries after it, and the leader commits
/// them with the follower's acknowledgments.
#[test]
fn test_server_sends_a_snapshot_to_a_follower_behind_the_log() {
    // The leader's database holds the entries up to 9, and its log the
    // entries 10 and 11 alone
    const APPLIED: i64 = 9;
    const HEAD: i64 = 11;
    for follower_head in [INVALID_OFFSET, 3] {
        let _ports = ports();
        let leader_dir = DataDir::new(&format!("snapshot-leader{follower_head}"));
        let follower_dir = DataDir::new(&format!("snapshot-follower{follower_head}"));
        seed_shard(&leader_dir, DEFAULT_NAMESPACE, APPLIED + 1..=HEAD, APPLIED);
        seed_shard(
            &follower_dir,
            DEFAULT_NAMESPACE,
            0..=follower_head,
            follower_head,
        );
        run(async |runtime| {
            let servers = [
                Server::bootstrap(ServerConfig::new(options(1, &leader_dir)))
                    .await
                    .unwrap(),
                Server::bootstrap(ServerConfig::new(options(2, &follower_dir)))
                    .await
                    .unwrap(),
            ];
            let [leader, follower] = servers.each_ref().map(|s| connect(s.internal_port()));
            let follower_address = format!("127.0.0.1:{}", servers[1].internal_port());
            let head: NewTermResponse = coordinate(&follower, NEW_TERM, &new_term_request(2)).await;
            assert_eq!(head.head_entry_id.offset, follower_head);
            let _: NewTermResponse = coordinate(&leader, NEW_TERM, &new_term_request(2)).await;
            let become_leader = BecomeLeaderRequest {
                namespace: DEFAULT_NAMESPACE.into(),
                shard: 0,
                term: 2,
                replication_factor: 2,
                follower_maps: [(follower_address, head.head_entry_id.into_option().unwrap())]
                    .into_iter()
                    .collect(),
                ..BecomeLeaderRequest::default()
            };
            let _: BecomeLeaderResponse = coordinate(&leader, BECOME_LEADER, &become_leader).await;

            let status = GetStatusRequest {
                shard: 0,
                ..GetStatusRequest::default()
            };
            wait_status(&leader, 0, |status| status.commit_offset >= HEAD).await;
            let follower: GetStatusResponse = coordinate(&follower, GET_STATUS, &status).await;
            assert!(follower.head_offset >= HEAD, "{follower:?}");
            for server in servers {
                server.close().await.unwrap();
            }

            // The follower holds the records of the snapshot
            let db = open_db(
                &runtime,
                &follower_dir,
                DEFAULT_NAMESPACE,
                Encoder::Hierarchical,
            )
            .await;
            assert!(db.read_commit_offset().await.unwrap() >= APPLIED);
            let wal = open_log(&follower_dir, DEFAULT_NAMESPACE, 0, 0).await;
            assert_eq!(wal.first_offset(), (APPLIED + 1) as u64);
            assert!(wal.head() > HEAD as u64);
            for offset in 0..=APPLIED {
                let request = GetRequest {
                    key: format!("key-{offset}").into(),
                    include_value: true,
                    ..GetRequest::default()
                };
                let bytes = request.encode_to_vec();
                let mut response = GetResponse::default();
                db.get(
                    &GetRequestView::decode_view(&bytes).unwrap(),
                    &mut GetBuf::new(),
                    &mut response,
                )
                .await
                .unwrap();
                assert_eq!(response.value.as_deref(), Some(b"value".as_slice()));
            }
            wal.close().await.unwrap();
            db.close().await.unwrap();
        });
    }
}

/// A split as Go's coordinator drives it (`shard_split_controller.go`): the
/// children are fenced in the term of the parent, and their members observe
/// the parent's leader, which seeds them with a snapshot and streams them its
/// entries, filtered to their hash range; the parent is frozen once its writes
/// are accepted, the children apply its last entry, the observers go, the
/// parent is fenced, and the children are elected in a term of their own. The
/// term of the parent pins FEATURE_SPLIT_DEFERRED_FILTER: the children hold
/// all the records of their parent until their leader deletes those of the
/// other child. Each child serves its records, from the snapshot and from the
/// entries, and none of the other child's.
#[test]
fn test_server_split_as_the_coordinator_drives_it() {
    const PARENT: i64 = 0;
    const CHILDREN: [i64; 2] = [1, 2];
    let _ports = ports();
    let dirs = ["split-parent", "split-left", "split-right"].map(DataDir::new);
    seed_shard(&dirs[0], DEFAULT_NAMESPACE, 0..=9, 9);
    for dir in &dirs[1..] {
        bind_instance(dir);
    }
    let middle = u32::MAX / 2;
    let ranges = [(0, middle), (middle + 1, u32::MAX)];
    let records: Vec<String> = (0..10)
        .map(|offset| format!("key-{offset}"))
        .chain((0..10).map(|i| format!("written-{i}")))
        .collect();

    run(async |_| {
        let mut servers = Vec::new();
        for dir in &dirs {
            let mut options = options(1, dir);
            options.feature_flags.authority_validation = Some(false);
            servers.push(Server::bootstrap(ServerConfig::new(options)).await.unwrap());
        }
        let internal: Vec<_> = servers.iter().map(Server::internal_port).collect();
        let public: Vec<_> = servers.iter().map(DataServer::public_port).collect();
        let metrics_port = servers[0].metrics_port().unwrap();
        let coordinators: Vec<_> = internal.iter().map(|&port| connect(port)).collect();
        let writer = connect(public[0]);

        let _: NewTermResponse =
            coordinate(&coordinators[0], NEW_TERM, &split_term(PARENT, 1)).await;
        let become_leader = BecomeLeaderRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: PARENT,
            term: 1,
            replication_factor: 1,
            features_supported: SPLIT_FEATURES.map(Into::into).to_vec(),
            ..BecomeLeaderRequest::default()
        };
        let _: BecomeLeaderResponse =
            coordinate(&coordinators[0], BECOME_LEADER, &become_leader).await;

        for (child, coordinator) in CHILDREN.into_iter().zip(&coordinators[1..]) {
            let _: NewTermResponse = coordinate(coordinator, NEW_TERM, &split_term(child, 1)).await;
        }
        for ((child, port), (min, max)) in CHILDREN.into_iter().zip(&internal[1..]).zip(ranges) {
            let observer = AddFollowerRequest {
                namespace: DEFAULT_NAMESPACE.into(),
                shard: PARENT,
                term: 1,
                follower_name: format!("127.0.0.1:{port}").into(),
                follower_head_entry_id: EntryId {
                    term: -1,
                    offset: -1,
                    ..EntryId::default()
                }
                .into(),
                observer: true,
                target_shard: Some(child),
                split_hash_range: hash_range(min, max).into(),
                split_parent_hash_range: hash_range(0, u32::MAX).into(),
                ..AddFollowerRequest::default()
            };
            let _: AddFollowerResponse =
                coordinate(&coordinators[0], ADD_FOLLOWER, &observer).await;
        }

        for key in &records[10..] {
            let write = WriteRequest {
                shard: Some(PARENT),
                puts: vec![put(key, format!("value-{key}"))],
                ..WriteRequest::default()
            };
            let _: WriteResponse = call(&writer, WRITE, &[], &write).await.unwrap();
        }

        let freeze = FreezeShardRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: PARENT,
            term: 1,
            frozen: true,
            ..FreezeShardRequest::default()
        };
        let frozen: FreezeShardResponse = coordinate(&coordinators[0], FREEZE_SHARD, &freeze).await;
        assert!(frozen.head_offset >= 10, "{frozen:?}");
        for (child, coordinator) in CHILDREN.into_iter().zip(&coordinators[1..]) {
            let applied = |status: &GetStatusResponse| status.commit_offset >= frozen.head_offset;
            wait_status(coordinator, child, applied).await;
        }

        let observed = |text: &str| {
            CHILDREN
                .into_iter()
                .zip(&internal[1..])
                .all(|(child, port)| {
                    let observer_key = format!("follower=\"127.0.0.1:{port}:{child}\"");
                    let labels = [observer_key.as_str(), "shard=\"0\""];
                    let acked = value(text, "oxia_server_observer_ack_offset_count", &labels);
                    let (follower, shard) = (
                        format!("follower=\"127.0.0.1:{port}\""),
                        format!("shard=\"{child}\""),
                    );
                    let labels = [follower.as_str(), shard.as_str()];
                    let completed = value(
                        text,
                        "oxia_server_observer_snapshots_completed_count_total",
                        &labels,
                    );
                    acked.is_some() && completed.is_some_and(|completed| completed >= 1.0)
                })
        };
        let mut text = String::new();
        for _ in 0..1000 {
            text = get_metrics(metrics_port);
            if observed(&text) {
                break;
            }
            oxia_rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(observed(&text), "{text}");

        for (child, port) in CHILDREN.into_iter().zip(&internal[1..]) {
            let remove = RemoveObserverRequest {
                namespace: DEFAULT_NAMESPACE.into(),
                shard: PARENT,
                term: 1,
                follower_name: format!("127.0.0.1:{port}").into(),
                target_shard: child,
                ..RemoveObserverRequest::default()
            };
            let _: RemoveObserverResponse =
                coordinate(&coordinators[0], REMOVE_OBSERVER, &remove).await;
        }
        let _: NewTermResponse =
            coordinate(&coordinators[0], NEW_TERM, &split_term(PARENT, 2)).await;
        for (child, coordinator) in CHILDREN.into_iter().zip(&coordinators[1..]) {
            let _: NewTermResponse = coordinate(coordinator, NEW_TERM, &split_term(child, 2)).await;
            let become_leader = BecomeLeaderRequest {
                namespace: DEFAULT_NAMESPACE.into(),
                shard: child,
                term: 2,
                replication_factor: 1,
                features_supported: SPLIT_FEATURES.map(Into::into).to_vec(),
                ..BecomeLeaderRequest::default()
            };
            let _: BecomeLeaderResponse =
                coordinate(coordinator, BECOME_LEADER, &become_leader).await;
        }

        for ((child, port), (min, max)) in CHILDREN.into_iter().zip(&public[1..]).zip(ranges) {
            let reader = connect(*port);
            let read = ReadRequest {
                shard: Some(child),
                gets: records
                    .iter()
                    .map(|key| GetRequest {
                        key: key.clone().into_bytes(),
                        include_value: true,
                        ..GetRequest::default()
                    })
                    .collect(),
                ..ReadRequest::default()
            };
            let read = start(&reader, READ, &[], &[&read.encode_to_vec()]).await;
            let messages = read.end().await.unwrap();
            let gets: Vec<GetResponse> = messages
                .iter()
                .flat_map(|message| ReadResponse::decode_from_slice(message).unwrap().gets)
                .collect();
            assert_eq!(gets.len(), records.len());
            for (key, get) in records.iter().zip(&gets) {
                let in_range = (min..=max).contains(&xxh332(key.as_bytes()));
                assert_eq!(
                    get.status.as_known() == Some(GetStatus::OK),
                    in_range,
                    "{child} {key}"
                );
                if in_range {
                    let value = if key.starts_with("key-") {
                        "value".to_owned()
                    } else {
                        format!("value-{key}")
                    };
                    assert_eq!(
                        get.value.as_deref(),
                        Some(value.as_bytes()),
                        "{child} {key}"
                    );
                }
            }
        }

        for (child, coordinator) in CHILDREN.into_iter().zip(&coordinators[1..]) {
            // The records of the other child go
            let deleted = |status: &GetStatusResponse| !status.shard_stats.split_filter_pending;
            wait_status(coordinator, child, deleted).await;
        }
        for server in servers {
            server.close().await.unwrap();
        }
    });

    for ((dir, child), (min, max)) in dirs[1..].iter().zip(CHILDREN).zip(ranges) {
        run(async |runtime| {
            let kv_factory = kvstore::Factory::new(
                StoreEnv::new(FileFs, runtime.clone()),
                kvstore::FactoryOptions {
                    data_dir: dir.0.clone(),
                    cache_size_mb: 1,
                    use_wal: false,
                    sync_data: false,
                },
            );
            let db = Db::open(&kv_factory, DEFAULT_NAMESPACE, child, None)
                .await
                .unwrap();
            assert!(db.deferred_split_filter().is_none());
            let mut buf = GetBuf::new();
            let inherited = db
                .raw_kv()
                .get(
                    b"__oxia/split-notifications",
                    kvstore::Comparison::Equal,
                    kvstore::IteratorOpts::NO_INTERNAL_KEYS,
                    &mut buf,
                )
                .await
                .unwrap();
            assert!(inherited, "{child}");
            for key in &records {
                let in_range = (min..=max).contains(&xxh332(key.as_bytes()));
                let mut buf = GetBuf::new();
                let stored = db
                    .raw_kv()
                    .get(
                        key.as_bytes(),
                        kvstore::Comparison::Equal,
                        kvstore::IteratorOpts::NO_INTERNAL_KEYS,
                        &mut buf,
                    )
                    .await
                    .unwrap();
                assert_eq!(stored, in_range, "{child} {key}");
            }
            db.close().await.unwrap();
        });
    }
}

#[test]
fn test_server_start_with_rpc_calls_the_followers_through_it() {
    let _ports = ports();
    let dir = DataDir::new("replication-rpc");
    let (events, received) = mpsc::channel();
    let new_rpc = {
        let events = Mutex::new(events);
        move |_: &Runtime, instance_id: Box<dyn Fn() -> String>| {
            let rpc = FakeReplicationRpc::default();
            let opened = events.lock().unwrap().clone();
            let closed = opened.clone();
            *rpc.get_replicate_stream.borrow_mut() = Box::new(move |follower| {
                let id = instance_id();
                opened.send(format!("open {follower} {id}")).unwrap();
                Ok(())
            });
            *rpc.close.borrow_mut() = Box::new(move || closed.send("close".to_owned()).unwrap());
            Rc::new(rpc)
        }
    };
    run(async |_| {
        let server =
            Server::bootstrap(ServerConfig::with_rpc(options(1, &dir), FileFs, new_rpc)).await;
        let server = server.unwrap();
        let client = connect(server.internal_port());
        bind(&client).await;
        let _: NewTermResponse = coordinate(&client, NEW_TERM, &new_term_request(1)).await;
        let no_entry = EntryId {
            term: -1,
            offset: -1,
            ..EntryId::default()
        };
        let become_leader = BecomeLeaderRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: 0,
            term: 1,
            replication_factor: 2,
            follower_maps: [("follower-1:6649".to_owned(), no_entry)]
                .into_iter()
                .collect(),
            ..BecomeLeaderRequest::default()
        };
        let _: BecomeLeaderResponse = coordinate(&client, BECOME_LEADER, &become_leader).await;
        assert_eq!(received.recv().unwrap(), "open follower-1:6649 cluster-a");
        server.close().await.unwrap();
        assert_eq!(received.try_iter().last().unwrap(), "close");
    });
}

/// Waits until the status of `shard` on the server of `client` is as `expected`.
async fn wait_status(client: &Client, shard: i64, expected: impl Fn(&GetStatusResponse) -> bool) {
    let request = GetStatusRequest {
        shard,
        ..GetStatusRequest::default()
    };
    let mut status = GetStatusResponse::default();
    for _ in 0..1000 {
        status = coordinate(client, GET_STATUS, &request).await;
        if expected(&status) {
            return;
        }
        oxia_rt::sleep(Duration::from_millis(10)).await;
    }
    panic!("the shard {shard} never got there: {status:?}");
}

/// The `NewTerm` of `shard` of the default namespace for `term`, which pins
/// [`SPLIT_FEATURES`] and the notifications, as the coordinator's split does.
fn split_term(shard: i64, term: i64) -> NewTermRequest {
    NewTermRequest {
        shard,
        options: NewTermOptions {
            enable_notifications: true,
            features: SPLIT_FEATURES.map(Into::into).to_vec(),
            ..NewTermOptions::default()
        }
        .into(),
        ..new_term_request(term)
    }
}

fn hash_range(min: u32, max: u32) -> Int32HashRange {
    Int32HashRange {
        min_hash_inclusive: min,
        max_hash_inclusive: max,
        ..Int32HashRange::default()
    }
}
