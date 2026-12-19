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

use std::future::pending;
use std::future::poll_fn;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use http::HeaderMap;
use oxia_common::constant::{
    METADATA_SPLIT_HASH_RANGE_MAX, METADATA_SPLIT_HASH_RANGE_MIN,
    METADATA_SPLIT_PARENT_HASH_RANGE_MAX, METADATA_SPLIT_PARENT_HASH_RANGE_MIN,
};
use oxia_proto::replication::{
    AddFollowerRequest, BecomeLeaderRequest, DeleteShardRequest, EntryId, FreezeShardRequest,
    FreezeShardResponse, GetStatusRequest, GetStatusResponse, LogEntry, NewTermRequest,
    RemoveObserverRequest, ServingStatus, TruncateRequest, TruncateResponse,
};
use oxia_runtime::{Runtime, Simulation};
use roble::sim::SimFs;

use oxia_common::rpc::connection::TcpDialer;

use super::*;
use crate::assignment::ShardAssignmentsDispatcher;
use crate::controller::lead::leader_controller::tests::NoProvider;
use crate::controller::shards_director::ShardsDirector;
use crate::db::kvstore::{self, FactoryOptions, StoreEnv};
use crate::db::tests::{Logs, poll_now};
use crate::router::inbox::{Inbox, ToCore, inbox};
use crate::router::method::{Port, find};
use crate::router::shards::{Shard, Shards};
use crate::router::stream::{CallerEnd, CoreId, Open, Streams, ToCaller};
use crate::router::table::Update;
use crate::rpc::rpc_provider::ReplicationRpcProvider;
use crate::rpc::rpc_provider::tests::FakeReplicationRpc;
use crate::wal;

const NAMESPACE: &str = "default";
const REMOVE_OBSERVER: &str = "/replication.OxiaCoordination/RemoveObserver";
const FREEZE_SHARD: &str = "/replication.OxiaCoordination/FreezeShard";
const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";
const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";
const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
const DELETE_SHARD: &str = "/replication.OxiaCoordination/DeleteShard";
const HANDSHAKE: &str = "/replication.OxiaCoordination/Handshake";
const TRUNCATE: &str = "/replication.OxiaLogReplication/Truncate";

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

#[test]
fn test_internal_new_term_follower_error() {
    simulate(async |env| {
        let director = env.shard(1);
        director
            .get_or_create_follower(NAMESPACE, 2, None)
            .await
            .unwrap();
        let (response, status) = env.call(&director, NEW_TERM, &new_term(1, 2)).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert!(response.is_some());

        let (_, status) = env.call(&director, NEW_TERM, &new_term(1, 1)).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        director.get_follower().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_new_term_leader_error() {
    simulate(async |env| {
        let director = env.leader(1, 2).await;
        let (_, status) = env.call(&director, NEW_TERM, &new_term(1, 1)).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        director.get_leader().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_become_leader_error() {
    simulate(async |env| {
        let director = env.shard(1);
        let (_, status) = env.call(&director, NEW_TERM, &new_term(1, 1)).await;
        assert_eq!(status.code(), Code::Ok, "{status}");

        let (_, status) = env
            .call(&director, BECOME_LEADER, &become_leader(1, 2))
            .await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );

        let (response, status) = env
            .call(&director, BECOME_LEADER, &become_leader(1, 1))
            .await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert!(response.is_some());
        director.get_leader().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_new_term_get_or_create_leader_error() {
    simulate(async |env| {
        let director = env.shard(1);
        Shard::close(Rc::clone(&director)).await;
        let (_, status) = env.call(&director, NEW_TERM, &new_term(1, 1)).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
    });
}

/// A coordinator that cancels BecomeLeader while the leader waits for its
/// followers to commit the entries of its log ends the call, as Go's leader
/// waits with the context of the call: it closes the cursors of the
/// followers it started.
#[test]
fn test_internal_become_leader_cancelled_while_the_followers_commit() {
    let fake = Rc::new(FakeReplicationRpc::default());
    fake.manual_acks.set(true);
    let rpc = {
        let fake = Rc::clone(&fake);
        move |_| fake
    };
    simulate_with(rpc, async |env| {
        let wal = wal::Factory::new(
            env.fs.clone(),
            env.runtime.clone(),
            wal::FactoryOptions {
                base_dir: "wal".into(),
                ..wal::FactoryOptions::default()
            },
        );
        let log = wal.new_wal(NAMESPACE, 1, NoProvider).await.unwrap();
        let entry = LogEntry {
            term: 1,
            offset: 0,
            ..LogEntry::default()
        };
        log.append(&entry).await.unwrap();
        log.close().await.unwrap();
        let director = env.shard(1);
        let (_, status) = env.call(&director, NEW_TERM, &new_term(1, 2)).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        let request = BecomeLeaderRequest {
            replication_factor: 2,
            follower_maps: [("f1".to_owned(), EntryId::default())]
                .into_iter()
                .collect(),
            ..become_leader(1, 2)
        };
        let head = Open {
            method: find(Port::Internal, BECOME_LEADER).unwrap(),
            shard: 1,
            term: None,
            metadata: HeaderMap::new(),
            deadline: None,
        };
        let request = Bytes::from(request.encode_to_vec());
        let (caller, end) = env.streams.open_here(head, Some(request));
        let served = env.runtime.spawn({
            let director = Rc::clone(&director);
            async move { serve(&director, end).await }
        });
        let mut served = served;
        let waited = env
            .runtime
            .timeout(Duration::from_secs(1), &mut served)
            .await;
        assert!(waited.is_err());
        assert_eq!(fake.open.get(), 1);

        drop(caller);
        served.await;

        assert_eq!(
            director.get_leader().unwrap().status(),
            oxia_proto::replication::ServingStatus::FENCED
        );
        assert_eq!(fake.open.get(), 0);
        director.get_leader().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_become_leader_get_or_create_leader_error() {
    simulate(async |env| {
        let director = env.shard(1);
        Shard::close(Rc::clone(&director)).await;
        let (_, status) = env
            .call(&director, BECOME_LEADER, &become_leader(1, 1))
            .await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
    });
}

#[test]
fn test_internal_add_follower() {
    simulate(async |env| {
        let follower = env.shard(2);
        follower
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap();
        let request = AddFollowerRequest {
            shard: 2,
            term: 1,
            follower_name: b"follower:6649".to_vec(),
            ..AddFollowerRequest::default()
        };
        let (_, status) = env.call(&follower, ADD_FOLLOWER, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );

        let leader = env.leader(1, 1).await;
        let request = AddFollowerRequest {
            shard: 1,
            term: 2,
            ..request
        };
        let (_, status) = env.call(&leader, ADD_FOLLOWER, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        follower.get_follower().unwrap().close().await.unwrap();
        leader.get_leader().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_freeze_shard_not_leader() {
    simulate(async |env| {
        let director = env.shard(1);
        director
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap();
        let request = FreezeShardRequest {
            shard: 1,
            term: 1,
            frozen: true,
            ..FreezeShardRequest::default()
        };
        let (_, status) = env.call(&director, FREEZE_SHARD, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        director.get_follower().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_truncate() {
    simulate(async |env| {
        let director = env.shard(1);
        director
            .get_or_create_follower(NAMESPACE, 2, None)
            .await
            .unwrap();
        env.call(&director, NEW_TERM, &new_term(1, 2)).await;
        let request = TruncateRequest {
            namespace: NAMESPACE.into(),
            shard: 1,
            term: 2,
            head_entry_id: EntryId {
                term: -1,
                offset: -1,
                ..EntryId::default()
            }
            .into(),
            ..TruncateRequest::default()
        };
        let (response, status) = env.call(&director, TRUNCATE, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        let response = TruncateResponse::decode_from_slice(&response.unwrap()).unwrap();
        assert_eq!(response.head_entry_id.offset, -1);

        // The follower truncates once, when it is fenced
        let (_, status) = env.call(&director, TRUNCATE, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidStatus)
        );
        director.get_follower().unwrap().close().await.unwrap();

        // The leader of another term can't become the follower
        let leader = env.leader(3, 1).await;
        let request = TruncateRequest {
            shard: 3,
            ..request
        };
        let (_, status) = env.call(&leader, TRUNCATE, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        leader.get_leader().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_replicate_follower_error() {
    for path in [REPLICATE, SEND_SNAPSHOT] {
        simulate(async |env| {
            // The leader of another term can't become the follower
            let director = env.leader(1, 2).await;
            let (_, status) = env.stream(&director, path, &[]).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::InvalidTerm),
                "{path}"
            );
            director.get_leader().unwrap().close().await.unwrap();
        });
    }
}

/// A follower that refuses the stream of the leader of a former term ends
/// it.
#[test]
fn test_internal_replicate_fails_in_the_follower() {
    simulate(async |env| {
        let director = env.shard(1);
        director
            .get_or_create_follower(NAMESPACE, 2, None)
            .await
            .unwrap();
        env.call(&director, NEW_TERM, &new_term(1, 2)).await;
        let (_, status) = env.stream(&director, REPLICATE, &[]).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        director.get_follower().unwrap().close().await.unwrap();
    });
}

/// A snapshot that the follower fails to install, here as it is closed, ends
/// the stream with the error of the follower.
#[test]
fn test_internal_send_snapshot_fails_in_the_follower() {
    simulate(async |env| {
        let director = env.shard(1);
        let follower = director
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap();
        follower.close().await.unwrap();
        let (_, status) = env.stream(&director, SEND_SNAPSHOT, &[]).await;
        assert_ne!(status.code(), Code::Ok, "{status:?}");
    });
}

/// The namespace of a replication stream is a header that comes once.
#[test]
fn test_internal_replicate_namespace_header() {
    let cases: [(&[&str], &str); 2] = [
        (&[], "Request must include 'namespace' metadata field"),
        (
            &[NAMESPACE, NAMESPACE],
            "Request must include 'namespace' metadata field only once",
        ),
    ];
    for path in [REPLICATE, SEND_SNAPSHOT] {
        for (namespaces, message) in cases {
            simulate(async |env| {
                let director = env.shard(1);
                let mut metadata = HeaderMap::new();
                for namespace in namespaces {
                    metadata.append(METADATA_NAMESPACE, namespace.parse().unwrap());
                }
                let head = Open {
                    method: find(Port::Internal, path).unwrap(),
                    shard: 1,
                    term: Some(1),
                    metadata,
                    deadline: None,
                };
                let (caller, end) = env.streams.open_here(head, None);
                serve(&director, end).await;
                let ToCaller::Close(status) = caller.next().await else {
                    panic!("the stream got a response")
                };
                assert_eq!(status.code(), Code::Unknown);
                assert_eq!(status.message(), message);
            });
        }
    }
}

#[test]
fn test_internal_get_status_follower_error() {
    simulate(async |env| {
        let director = env.shard(1);
        Shard::close(Rc::clone(&director)).await;
        let request = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let (_, status) = env.call(&director, GET_STATUS, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
    });
}

/// A status asked while the shard becomes a follower waits for the follower,
/// as Go's `GetFollower` waits for the lock of the director: the shard is
/// never without a controller in between.
#[test]
fn test_internal_get_status_while_the_shard_becomes_a_follower() {
    simulate(async |env| {
        let director = env.shard(1);
        env.call(&director, NEW_TERM, &new_term(1, 1)).await;

        let request = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let (_, status) = env
            .call_while_becoming_a_follower(&director, GET_STATUS, &request)
            .await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        Shard::close(director).await;
    });
}

/// A new term while the shard becomes a follower is the follower's, as Go's
/// `NewTerm` waits for the lock of the director to get it: the follower stays.
#[test]
fn test_internal_new_term_while_the_shard_becomes_a_follower() {
    simulate(async |env| {
        let director = env.shard(1);
        env.call(&director, NEW_TERM, &new_term(1, 1)).await;

        let (_, status) = env
            .call_while_becoming_a_follower(&director, NEW_TERM, &new_term(1, 2))
            .await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        let follower = director.get_follower().unwrap();
        assert_eq!(follower.term(), 2);
        Shard::close(director).await;
    });
}

#[test]
fn test_internal_get_status_director_error() {
    simulate(async |env| {
        // Neither a follower nor a leader
        let director = env.shard(1);
        let request = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let (_, status) = env.call(&director, GET_STATUS, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotMember)
        );
        Shard::close(director).await;
    });
}

#[test]
fn test_internal_delete_shard() {
    simulate(async |env| {
        let director = env.leader(1, 1).await;
        let request = DeleteShardRequest {
            namespace: NAMESPACE.into(),
            shard: 1,
            term: 1,
            ..DeleteShardRequest::default()
        };
        let (response, status) = env.call(&director, DELETE_SHARD, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert!(response.is_some());
        Shard::close(director).await;
    });
}

/// A coordinator that goes away before the shard reads its request ends the
/// call without an answer, whatever the method.
#[test]
fn test_internal_call_cancelled_before_its_request() {
    simulate(async |env| {
        let director = env.leader(1, 1).await;
        let methods = [
            NEW_TERM,
            BECOME_LEADER,
            TRUNCATE,
            DELETE_SHARD,
            ADD_FOLLOWER,
            REMOVE_OBSERVER,
            FREEZE_SHARD,
            GET_STATUS,
        ];
        for path in methods {
            let head = Open {
                method: find(Port::Internal, path).unwrap(),
                shard: 1,
                term: None,
                metadata: HeaderMap::new(),
                deadline: None,
            };
            let (caller, end) = env.streams.open_here(head, None);
            drop(caller);
            serve(&director, end).await;
        }
        director.get_leader().unwrap().close().await.unwrap();
    });
}

/// A coordinator that goes away once it sent its request gets no answer.
#[test]
fn test_internal_call_cancelled_after_its_request() {
    simulate(async |env| {
        let director = env.shard(1);
        let head = Open {
            method: find(Port::Internal, NEW_TERM).unwrap(),
            shard: 1,
            term: None,
            metadata: HeaderMap::new(),
            deadline: None,
        };
        let request = Bytes::from(new_term(1, 1).encode_to_vec());
        let (caller, end) = env.streams.open_here(head, Some(request));
        env.fs.pause_at(1);
        let mut served = pin!(serve(&director, end));
        assert!(poll_now(served.as_mut()).is_pending());
        drop(caller);
        served.await;
        assert_eq!(
            director.get_leader().unwrap().status(),
            oxia_proto::replication::ServingStatus::FENCED
        );
        director.get_leader().unwrap().close().await.unwrap();
    });
}

/// A request that isn't a message of the method ends the call, as grpc-go
/// answers one that it can't decode.
#[test]
fn test_internal_call_with_a_request_that_does_not_decode() {
    simulate(async |env| {
        let director = env.shard(1);
        let head = Open {
            method: find(Port::Internal, NEW_TERM).unwrap(),
            shard: 1,
            term: None,
            metadata: HeaderMap::new(),
            deadline: None,
        };
        let (caller, end) = env
            .streams
            .open_here(head, Some(Bytes::from_static(b"\xff")));
        serve(&director, end).await;
        let ToCaller::Close(status) = caller.next().await else {
            panic!("the call got a response")
        };
        assert_eq!(status.code(), Code::Internal);
        assert!(
            status
                .message()
                .starts_with("error decoding the request message"),
            "{status}"
        );
        Shard::close(director).await;
    });
}

/// A method that isn't for a shard, which the router answers itself.
#[test]
fn test_internal_method_not_for_a_shard() {
    simulate(async |env| {
        let director = env.shard(1);
        let (_, status) = env.call(&director, HANDSHAKE, &new_term(1, 1)).await;
        assert_eq!(status.code(), Code::Unimplemented, "{status}");
        Shard::close(director).await;
    });
}

/// The calls of the coordinator are logged, with their shard and term.
#[test]
fn test_internal_calls_log_their_requests() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let director = env.shard(1);
            env.call(&director, NEW_TERM, &new_term(1, 1)).await;
            env.call(&director, BECOME_LEADER, &become_leader(1, 1))
                .await;
            let request = RemoveObserverRequest {
                shard: 1,
                term: 1,
                ..RemoveObserverRequest::default()
            };
            env.call(&director, REMOVE_OBSERVER, &request).await;
            let request = FreezeShardRequest {
                shard: 1,
                term: 1,
                ..FreezeShardRequest::default()
            };
            env.call(&director, FREEZE_SHARD, &request).await;
            director.get_leader().unwrap().close().await.unwrap();
        });
    });
    for message in [
        "Received NewTerm request",
        "Received BecomeLeader request",
        "Received RemoveObserver request",
        "Received FreezeShard request",
    ] {
        assert!(
            logs.iter().any(|line| line.contains(message)),
            "{message}: {logs:?}"
        );
    }
}

#[test]
fn test_internal_add_follower_to_the_leader() {
    let fake = Rc::new(FakeReplicationRpc::default());
    let rpc = {
        let fake = Rc::clone(&fake);
        move |_| fake
    };
    simulate_with(rpc, async |env| {
        let director = env.shard(1);
        env.call(&director, NEW_TERM, &new_term(1, 1)).await;
        let request = BecomeLeaderRequest {
            replication_factor: 2,
            ..become_leader(1, 1)
        };
        let (_, status) = env.call(&director, BECOME_LEADER, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        let request = AddFollowerRequest {
            shard: 1,
            term: 1,
            follower_name: b"follower:6649".to_vec(),
            follower_head_entry_id: EntryId {
                term: -1,
                offset: -1,
                ..EntryId::default()
            }
            .into(),
            ..AddFollowerRequest::default()
        };
        let (response, status) = env.call(&director, ADD_FOLLOWER, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert!(response.is_some());
        director.get_leader().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_get_status_of_the_leader() {
    simulate(async |env| {
        let director = env.leader(1, 1).await;
        let request = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let (response, status) = env.call(&director, GET_STATUS, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        let response = GetStatusResponse::decode_from_slice(&response.unwrap()).unwrap();
        assert_eq!(response.term, 1);
        assert_eq!(response.status.as_known(), Some(ServingStatus::LEADER));
        Shard::close(director).await;
    });
}

#[test]
fn test_internal_replication_streams_that_the_leader_ends() {
    for path in [REPLICATE, SEND_SNAPSHOT] {
        simulate(async |env| {
            let director = env.shard(1);
            director
                .get_or_create_follower(NAMESPACE, 1, None)
                .await
                .unwrap();
            env.call(&director, NEW_TERM, &new_term(1, 1)).await;
            let (_, status) = env.stream(&director, path, &[]).await;
            assert_eq!(status.code(), Code::Ok, "{path}: {status}");
            director.get_follower().unwrap().close().await.unwrap();
        });
    }
}

fn new_term(shard: i64, term: i64) -> NewTermRequest {
    NewTermRequest {
        namespace: NAMESPACE.into(),
        shard,
        term,
        ..NewTermRequest::default()
    }
}

fn become_leader(shard: i64, term: i64) -> BecomeLeaderRequest {
    BecomeLeaderRequest {
        namespace: NAMESPACE.into(),
        shard,
        term,
        replication_factor: 1,
        ..BecomeLeaderRequest::default()
    }
}

/// The lines that `run` logs from the module, from the info level on.
fn capture_logs(run: impl FnOnce()) -> Vec<String> {
    // With a second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    logs.text()
        .lines()
        .filter(|line| line.contains(" oxia_dataserver::internal_rpc_server: "))
        .map(str::to_owned)
        .collect()
}

type Headers = &'static [(&'static str, &'static str)];

type Sd<R = ReplicationRpcProvider> = ShardDirector<SimFs, R>;

struct Env<R: ReplicationRpc + 'static = ReplicationRpcProvider> {
    runtime: Runtime,
    fs: SimFs,
    shards: Rc<Shards<Sd<R>>>,
    streams: Rc<Streams>,
    _inbox: Inbox<ToCore>,
}

impl<R: ReplicationRpc + 'static> Env<R> {
    /// The director of `shard`, which the core runs.
    fn shard(&self, shard: i64) -> Rc<Sd<R>> {
        self.shards.take(Update::Added {
            shard,
            core: CoreId(0),
        });
        self.shards.running(shard).unwrap()
    }

    /// The director of `shard`, whose leader leads `term` alone.
    async fn leader(&self, shard: i64, term: i64) -> Rc<Sd<R>> {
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
            .become_leader(
                &BecomeLeaderRequestView::decode_view(&bytes).unwrap(),
                pending(),
            )
            .await
            .unwrap();
        director
    }

    /// Opens a stream of `path` to the shard of `director`, of term 1 in the
    /// default namespace, with `headers` too.
    fn open(
        &self,
        director: &Rc<Sd<R>>,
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
        director: &Rc<Sd<R>>,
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

    /// Calls `path` of the shard of `director` with `request` while the shard,
    /// whose leader is fenced, becomes a follower: once the leader is closed,
    /// and while the follower opens its files.
    async fn call_while_becoming_a_follower(
        &self,
        director: &Rc<Sd<R>>,
        path: &str,
        request: &impl Message,
    ) -> (Option<Bytes>, Status) {
        let mut creating = pin!(director.get_or_create_follower(NAMESPACE, 1, None));
        let between = || director.get_follower().is_err() && director.get_leader().is_err();
        while !between() {
            self.fs.pause_at(1);
            assert!(poll_now(creating.as_mut()).is_pending());
            self.runtime.sleep(Duration::from_millis(1)).await;
        }
        let mut call = pin!(self.call(director, path, request));
        let mut created = false;
        // The call first, while the follower opens: the operation that
        // resumes is counted already
        self.fs.pause_at(2);
        let answer = poll_fn(|cx| {
            if let Poll::Ready(answer) = call.as_mut().poll(cx) {
                return Poll::Ready(answer);
            }
            if !created && let Poll::Ready(created_follower) = creating.as_mut().poll(cx) {
                created_follower.unwrap();
                created = true;
            }
            Poll::Pending
        })
        .await;
        if !created {
            creating.await.unwrap();
        }
        answer
    }

    /// Calls `path` of the shard of `director` with `request`: its response,
    /// if any, and the status it ends with.
    async fn call(
        &self,
        director: &Rc<Sd<R>>,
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
    simulate_with(
        |runtime| ReplicationRpcProvider::new(runtime, None, Rc::new(TcpDialer), String::new),
        test,
    );
}

/// Runs `test` on the shards of a core whose followers `rpc` reaches.
fn simulate_with<R: ReplicationRpc + 'static>(
    rpc: impl FnOnce(Runtime) -> Rc<R>,
    test: impl AsyncFnOnce(Env<R>),
) {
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
        fs.clone(),
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: "wal".into(),
            ..wal::FactoryOptions::default()
        },
    );
    let rpc = rpc(runtime.clone());
    let assignments = Rc::new(ShardAssignmentsDispatcher::new());
    let director = ShardsDirector::new(runtime.clone(), kv, wal, rpc, assignments);
    let (control, _control_inbox) = inbox();
    let shards = Shards::new(CoreId(0), control, move |shard, entry| {
        director.new_shard(shard, entry)
    });
    let (sender, core_inbox) = inbox();
    let streams = Streams::new(CoreId(0), vec![sender]);
    crate::tests::logged(|| {
        simulation.block_on(test(Env {
            runtime,
            fs: fs.clone(),
            shards,
            streams,
            _inbox: core_inbox,
        }))
    });
}
