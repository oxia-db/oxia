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

use super::fixtures::*;
use super::*;

/// A leader whose log no longer starts at 0, as after a trimming, sends a
/// snapshot of its database through the real `SendSnapshot` path to a
/// follower that is empty, and to one behind the first entry of its log: the
/// follower installs it, gets the entries after it, and the leader commits
/// them with the follower's acknowledgments.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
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
        let leader = Server::try_new(options(1, &leader_dir)).unwrap();
        let follower = Server::try_new(options(1, &follower_dir)).unwrap();
        let follower_address = format!("127.0.0.1:{}", follower.internal_port());
        let (leader_port, follower_port) = (leader.internal_port(), follower.internal_port());
        Runtime::block_on_compio(|runtime| async move {
            let leader = connect(&runtime, leader_port).await;
            let follower = connect(&runtime, follower_port).await;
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
            for _ in 0..1000 {
                let leader: GetStatusResponse = coordinate(&leader, GET_STATUS, &status).await;
                if leader.commit_offset >= HEAD {
                    break;
                }
                runtime.sleep(Duration::from_millis(10)).await;
            }
            let leader: GetStatusResponse = coordinate(&leader, GET_STATUS, &status).await;
            assert!(leader.commit_offset >= HEAD, "the follower never caught up");
            let follower: GetStatusResponse = coordinate(&follower, GET_STATUS, &status).await;
            assert!(follower.head_offset >= HEAD, "{follower:?}");
        })
        .unwrap();
        leader.close().unwrap();
        follower.close().unwrap();

        // The follower holds the records of the snapshot
        Runtime::block_on_compio(|runtime| async move {
            let (db, wal) = open_shard(
                &runtime,
                &follower_dir,
                DEFAULT_NAMESPACE,
                Encoder::Hierarchical,
            )
            .await;
            assert!(db.read_commit_offset().await.unwrap() >= APPLIED);
            assert_eq!(wal.first_offset(), APPLIED + 1);
            assert!(wal.last_offset() >= HEAD);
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
        })
        .unwrap();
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
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_split_as_the_coordinator_drives_it() {
    const PARENT: i64 = 0;
    const CHILDREN: [i64; 2] = [1, 2];
    let _ports = ports();
    let dirs = ["split-parent", "split-left", "split-right"].map(DataDir::new);
    seed_shard(&dirs[0], DEFAULT_NAMESPACE, 0..=9, 9);
    for dir in &dirs[1..] {
        bind_instance(dir);
    }
    let servers = dirs.each_ref().map(|dir| {
        let mut options = options(1, dir);
        options.feature_flags.authority_validation = Some(false);
        Server::try_new(options).unwrap()
    });
    let internal = servers.each_ref().map(Server::internal_port);
    let public = servers.each_ref().map(Server::public_port);
    let metrics_port = servers[0].metrics.as_ref().unwrap().port();
    let middle = u32::MAX / 2;
    let ranges = [(0, middle), (middle + 1, u32::MAX)];
    let records: Vec<String> = (0..10)
        .map(|offset| format!("key-{offset}"))
        .chain((0..10).map(|i| format!("written-{i}")))
        .collect();

    let all_records = records.clone();
    Runtime::block_on_compio(|runtime| async move {
        let mut coordinators = Vec::new();
        for port in internal {
            coordinators.push(connect(&runtime, port).await);
        }
        let writer = connect(&runtime, public[0]).await;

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
            let write = PbWriteRequest {
                shard: Some(PARENT),
                puts: vec![put(key, format!("value-{key}"))],
                ..PbWriteRequest::default()
            };
            let (call, _send) = start(&writer, WRITE, &[], &[&write.encode_to_vec()]).await;
            let (_, (code, message, _)) = answer(call).await;
            assert_eq!(code, "0", "{message}");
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
            let status = GetStatusRequest {
                shard: child,
                ..GetStatusRequest::default()
            };
            let mut caught_up = false;
            for _ in 0..1000 {
                let response: GetStatusResponse =
                    coordinate(coordinator, GET_STATUS, &status).await;
                if response.commit_offset >= frozen.head_offset {
                    caught_up = true;
                    break;
                }
                runtime.sleep(Duration::from_millis(10)).await;
            }
            assert!(caught_up, "the child {child} never applied the last entry");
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
            let response = get_metrics(metrics_port);
            text = response.split_once("\r\n\r\n").unwrap().1.to_owned();
            if observed(&text) {
                break;
            }
            runtime.sleep(Duration::from_millis(10)).await;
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
            let reader = connect(&runtime, *port).await;
            let read = PbReadRequest {
                shard: Some(child),
                gets: records
                    .iter()
                    .map(|key| GetRequest {
                        key: key.clone().into_bytes(),
                        include_value: true,
                        ..GetRequest::default()
                    })
                    .collect(),
                ..PbReadRequest::default()
            };
            let (call, _send) = start(&reader, READ, &[], &[&read.encode_to_vec()]).await;
            let (messages, (code, message, _)) = answer(call).await;
            assert_eq!(code, "0", "{message}");
            let gets: Vec<GetResponse> = messages
                .iter()
                .flat_map(|message| ReadResponse::decode_from_slice(message).unwrap().gets)
                .collect();
            assert_eq!(gets.len(), records.len());
            for (key, get) in records.iter().zip(&gets) {
                let in_range = (min..=max).contains(&xxh332(key.as_bytes()));
                assert_eq!(
                    get.status.as_known() == Some(PbStatus::OK),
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
            let status = GetStatusRequest {
                shard: child,
                ..GetStatusRequest::default()
            };
            let mut deleted = false;
            for _ in 0..1000 {
                let response: GetStatusResponse =
                    coordinate(coordinator, GET_STATUS, &status).await;
                if !response.shard_stats.split_filter_pending {
                    deleted = true;
                    break;
                }
                runtime.sleep(Duration::from_millis(10)).await;
            }
            assert!(
                deleted,
                "the child {child} kept the records of the other child"
            );
        }
    })
    .unwrap();
    for server in servers {
        server.close().unwrap();
    }

    for ((dir, child), (min, max)) in dirs[1..].iter().zip(CHILDREN).zip(ranges) {
        let records = all_records.clone();
        Runtime::block_on_compio(|runtime| async move {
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
        })
        .unwrap();
    }
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_server_new_with_replication_rpc_calls_the_followers_through_it() {
    let _ports = ports();
    let dir = DataDir::new("replication-rpc");
    let (events, received) = mpsc::channel();
    let server = Server::try_new_with_replication_rpc(options(1, &dir), move |_, instance_id| {
        let rpc = FakeReplicationRpc::default();
        let opened = events.clone();
        *rpc.get_replicate_stream.borrow_mut() = Box::new(move |follower| {
            opened
                .send(format!("open {follower} {}", instance_id()))
                .unwrap();
            Ok(())
        });
        let closed = events.clone();
        *rpc.close.borrow_mut() = Box::new(move || closed.send("close".to_owned()).unwrap());
        Rc::new(rpc)
    })
    .unwrap();
    let port = server.internal_port();
    Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, port).await;
        bind(&client).await;
        let _: NewTermResponse = coordinate(&client, NEW_TERM, &new_term_request(1)).await;
        let become_leader = BecomeLeaderRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: 0,
            term: 1,
            replication_factor: 2,
            follower_maps: [(
                "follower-1:6649".to_owned(),
                EntryId {
                    term: -1,
                    offset: -1,
                    ..EntryId::default()
                },
            )]
            .into_iter()
            .collect(),
            ..BecomeLeaderRequest::default()
        };
        let _: BecomeLeaderResponse = coordinate(&client, BECOME_LEADER, &become_leader).await;
    })
    .unwrap();

    assert_eq!(received.recv().unwrap(), "open follower-1:6649 cluster-a");
    server.close().unwrap();
    assert_eq!(received.try_iter().last().unwrap(), "close");
}
