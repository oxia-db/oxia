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

//! Component scenarios of the data server's router (docs/rust/5-testing.md
//! §5, C-HANDSHAKE, C-ASSIGN and C-ROUTER): one real server of three cores,
//! called through its gRPC ports from many connections at once. Each core
//! accepts the connections of its own socket of the port, so the calls of a
//! test reach every core, and compio-sim runs the cores' threads, and so the
//! reads of their inboxes, in an order that follows from the seed.

#![cfg(compio_sim)]

use std::cell::Cell;
use std::iter;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::time::Duration;

use buffa::Message;
use bytes::Bytes;
use http::{HeaderMap, HeaderValue};
use oxia_config::DEFAULT_NAMESPACE;
use oxia_dsapi::headers::METADATA_INSTANCE_ID;
use oxia_error::{Code, ProtocolError, Status};
use oxia_integration::Cluster;
use oxia_metrics::grpc::RpcType;
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, NamespaceShardsAssignment, ReadRequest, ShardAssignment, ShardAssignments,
    ShardAssignmentsRequest,
};
use oxia_proto::replication::{
    BecomeLeaderRequest, DeleteShardRequest, GetInfoRequest, GetStatusRequest, GetStatusResponse,
    HandshakeRequest, HandshakeResponse, HandshakeStatus, NewTermRequest, ServingStatus,
};
use oxia_rpc::client_pool::ClientPool;
use oxia_rpc::connection::Connection;
use oxia_rt::Runtime;

/// The cores of the server.
const CORES: usize = 3;

/// How many connections a test opens to reach every core: each core takes
/// the connections that its socket of the port is dealt, by the client's
/// address.
const CONNECTIONS: usize = 12;

/// The instance that the tests bind the server to.
const INSTANCE: &str = "cluster-a";

/// The shards of the default namespace that the calls of C-ROUTER ask for.
const SHARDS: i64 = 3;

/// What the terms of the `DeleteShard`s start from: above every other term, as
/// the coordinator deletes a shard in its current term. A delete in an older
/// term than its leader's closes the leader and fails, which leaves the shard
/// closed until the server restarts, as in Go.
const DELETE_TERMS: i64 = 1 << 40;

const HANDSHAKE: &str = "/replication.OxiaCoordination/Handshake";
const GET_INFO: &str = "/replication.OxiaCoordination/GetInfo";
const PUSH: &str = "/replication.OxiaCoordination/PushShardAssignments";
const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
const DELETE_SHARD: &str = "/replication.OxiaCoordination/DeleteShard";
const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
const GET_SHARD_ASSIGNMENTS: &str = "/io.oxia.proto.v1.OxiaClient/GetShardAssignments";
const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";

const BOUND: HandshakeStatus = HandshakeStatus::HANDSHAKE_STATUS_BOUND;
const ALREADY_BOUND: HandshakeStatus = HandshakeStatus::HANDSHAKE_STATUS_ALREADY_BOUND;
const MISMATCH: HandshakeStatus = HandshakeStatus::HANDSHAKE_STATUS_MISMATCH;

/// The calls that follow a handshake carry the id, and may come to any core:
/// none refuses them, though each reads its inbox at times of its own.
#[test]
fn test_internal_handshake_binds_every_core_before_it_answers() {
    oxia_integration::test(
        "test_internal_handshake_binds_every_core_before_it_answers",
        |runtime| async move {
            let cluster = started().await;
            let internal = connections(&runtime, &cluster.internal_address(0), CONNECTIONS);
            for connection in &internal {
                let status = get_info(connection, INSTANCE).await.unwrap_err();
                let error = ProtocolError::from_status(&status);
                assert_eq!(error, Some(ProtocolError::NotInitialized));
            }

            assert_eq!(handshake(&internal[0], INSTANCE).await.unwrap(), BOUND);

            for connection in &internal {
                get_info(connection, INSTANCE).await.unwrap();
            }
        },
    );
}

/// Two handshakes at once, each on a connection of its own: one binds the
/// server, and the other finds it bound, to the same instance or to another;
/// every core is bound to the first.
#[test]
fn test_internal_handshake_from_two_coordinators() {
    oxia_integration::test(
        "test_internal_handshake_from_two_coordinators",
        |runtime| async move {
            for (other, found) in [(INSTANCE, ALREADY_BOUND), ("cluster-b", MISMATCH)] {
                let cluster = started().await;
                let target = cluster.internal_address(0);
                let shakes: Vec<_> = [INSTANCE, other]
                    .into_iter()
                    .map(|id| {
                        let (runtime, target) = (runtime.clone(), target.clone());
                        runtime.clone().spawn(async move {
                            pause(&runtime).await;
                            let connection = connect(&runtime, &target);
                            (id, handshake(&connection, id).await)
                        })
                    })
                    .collect();
                let mut answers = Vec::new();
                for shake in shakes {
                    answers.push(shake.await);
                }
                let first = answers
                    .iter()
                    .position(|(_, answer)| matches!(answer, Ok(BOUND)));
                let (bound, _) = answers.remove(first.expect("a handshake binds the server"));
                assert_eq!(*answers[0].1.as_ref().unwrap(), found);

                for connection in connections(&runtime, &target, CONNECTIONS) {
                    get_info(&connection, bound).await.unwrap();
                    if other != INSTANCE {
                        let refused = get_info(&connection, answers[0].0).await;
                        let refused = refused.map_err(|status| status.code());
                        assert_eq!(refused, Err(Code::PermissionDenied));
                    }
                }
                cluster.close(0).await;
            }
        },
    );
}

/// Two coordinators that push at once, each on a connection of its own, as
/// one does that doesn't know yet that another was elected: every core ends
/// up with the same assignments, which the clients read on the public port,
/// though each core reads its inbox at times of its own.
#[test]
fn test_push_shard_assignments_in_one_order() {
    oxia_integration::test(
        "test_push_shard_assignments_in_one_order",
        |runtime| async move {
            let cluster = started().await;
            let target = cluster.internal_address(0);
            let bound = handshake(&connect(&runtime, &target), INSTANCE).await;
            assert_eq!(bound.unwrap(), BOUND);
            let public = cluster.public_address(0);
            let pushes: Vec<_> = ["a", "b"]
                .into_iter()
                .map(|name| {
                    let (runtime, target, public) =
                        (runtime.clone(), target.clone(), public.clone());
                    runtime.clone().spawn(async move {
                        let connection = connect(&runtime, &target);
                        let stream = connection
                            .new_stream(PUSH, RpcType::ClientStream, instance(INSTANCE), None)
                            .await
                            .expect("the push opens");
                        for i in 0..5 {
                            pause(&runtime).await;
                            let leader = format!("{name}{i}");
                            let pushed = stream.send_msg(assignments(&leader, &public)).await;
                            pushed.expect("the push goes through");
                        }
                        stream.close_send();
                        while stream.recv_msg().await.expect("the push ends").is_some() {}
                    })
                })
                .collect();
            for push in pushes {
                push.await;
            }
            settle(&runtime).await;

            let mut leaders = Vec::new();
            for connection in connections(&runtime, &public, CONNECTIONS) {
                leaders.push(leader_of(&connection).await);
            }
            assert!(["a4", "b4"].contains(&&*leaders[0]), "{leaders:?}");
            assert!(leaders.iter().all(|l| *l == leaders[0]), "{leaders:?}");
        },
    );
}

/// Calls from many connections to a few shards, which open them (`NewTerm`),
/// make them leaders (`BecomeLeader`), ask for them (`GetStatus`, `Read`) and
/// delete them (`DeleteShard`), whatever the order that the tasks run in, and
/// however late each core reads its inbox: every call ends, with an answer of
/// Oxia's protocol, never with the error of a shard that runs twice or that a
/// core lost; every core ends up knowing where each shard runs; and once a
/// shard is deleted, no core has it, and a new term opens it again.
#[test]
#[cfg_attr(
    compio_sim,
    ignore = "roble releases the directory lock only when compio's deferred close of the lock file runs, so an immediate reopen gets Locked; un-skip once roble releases the lock in close()"
)]
fn test_router_call_finds_the_shards_that_come_and_go() {
    oxia_integration::test(
        "test_router_call_finds_the_shards_that_come_and_go",
        |runtime| async move {
            let cluster = started().await;
            let internal = cluster.internal_address(0);
            let public = cluster.public_address(0);
            let coordinator = connect(&runtime, &internal);
            assert_eq!(handshake(&coordinator, INSTANCE).await.unwrap(), BOUND);
            let push = coordinator
                .new_stream(PUSH, RpcType::ClientStream, instance(INSTANCE), None)
                .await
                .expect("the push opens");
            let pushed = push.send_msg(assignments(&public, &public)).await;
            pushed.expect("the push goes through");
            settle(&runtime).await;

            let terms = Rc::new(Cell::new(0));
            let callers: Vec<_> = (0..9)
                .map(|_| {
                    let targets = (internal.clone(), public.clone());
                    runtime.spawn(call_any(runtime.clone(), targets, Rc::clone(&terms)))
                })
                .collect();
            let calls = async {
                for caller in callers {
                    caller.await;
                }
            };
            let ended = runtime.timeout(Duration::from_secs(60), calls).await;
            assert!(ended.is_ok(), "a call doesn't end");
            settle(&runtime).await;

            let everywhere = connections(&runtime, &internal, CONNECTIONS);
            for shard in 0..SHARDS {
                let first = status(&everywhere[0], shard).await;
                for connection in &everywhere {
                    assert_eq!(status(connection, shard).await, first, "shard {shard}");
                }
                let term = terms.get() + 1;
                terms.set(term);
                let deleted = delete_shard(&coordinator, shard, DELETE_TERMS + term).await;
                assert!(deleted.is_ok(), "shard {shard} {first:?} {deleted:?}");
                for connection in &everywhere {
                    let gone = status(connection, shard).await;
                    assert_eq!(gone, Err(Code::Aborted), "shard {shard}");
                }
                new_term(&coordinator, shard, term).await.unwrap();
                for connection in &everywhere {
                    let fenced = status(connection, shard).await;
                    assert_eq!(fenced, Ok((term, ServingStatus::FENCED)), "shard {shard}");
                }
            }
        },
    );
}

/// Makes a few calls, one after the other, each to any method and any shard,
/// with a new term for those that take one, and checks the answer of each:
/// one of Oxia's protocol, from a shard that the server opened once.
async fn call_any(runtime: Runtime, (internal, public): (String, String), terms: Rc<Cell<i64>>) {
    let internal = connect(&runtime, &internal);
    let public = connect(&runtime, &public);
    for _ in 0..5 {
        let shard = i64::try_from(runtime.random_below(3)).expect("a shard");
        let term = terms.get() + 1;
        terms.set(term);
        let call = async {
            match runtime.random_below(5) {
                0 => new_term(&internal, shard, term).await,
                1 => become_leader(&internal, shard, term).await,
                2 => delete_shard(&internal, shard, DELETE_TERMS + term).await,
                3 => status(&internal, shard)
                    .await
                    .map(drop)
                    .map_err(|code| Status::new(code, "")),
                _ => read(&public, shard).await,
            }
        };
        if runtime.random_below(8) == 0 {
            // A client that goes away in the middle of its call
            let _ = runtime.timeout(Duration::from_millis(1), call).await;
            continue;
        }
        if let Err(status) = call.await {
            assert!(is_protocol(&status), "shard {shard}: {status}");
        }
        pause(&runtime).await;
    }
}

/// Whether `status` is a refusal of Oxia's protocol, which a server answers
/// for a shard in a state that the call doesn't expect (`ResourceUnavailable`
/// for one that a concurrent `DeleteShard` closes under the call), or a
/// status of `GetStatus` (which [`status`] gives as its code alone): none of
/// an error that the router shouldn't make, as that of a shard that two cores
/// open, or a core that isn't bound.
fn is_protocol(status: &Status) -> bool {
    if status.message().is_empty() {
        return status.code() == Code::Aborted;
    }
    ProtocolError::from_status(status)
        .is_some_and(|refused| refused != ProtocolError::NotInitialized)
}

/// A server of [`CORES`] cores that runs.
async fn started() -> Cluster {
    let cluster = Cluster::new(1, NonZeroUsize::new(CORES).expect("cores"));
    cluster.start(0).await.expect("the server starts");
    cluster
}

/// A connection to `target`, from a pool of its own, so a connection of its
/// own.
fn connect(runtime: &Runtime, target: &str) -> Rc<Connection> {
    ClientPool::new(runtime, None, None)
        .replication_rpc(target)
        .expect("a target of host:port")
}

/// `n` connections to `target`.
fn connections(runtime: &Runtime, target: &str, n: usize) -> Vec<Rc<Connection>> {
    iter::repeat_with(|| connect(runtime, target))
        .take(n)
        .collect()
}

/// Leaves the other tasks some time, or none.
async fn pause(runtime: &Runtime) {
    let pause = Duration::from_millis(runtime.random_below(4));
    runtime.sleep(pause).await;
}

/// Lets the server do what it can: the time of a simulation moves once every
/// task waits.
async fn settle(runtime: &Runtime) {
    runtime.sleep(Duration::from_secs(1)).await;
}

/// The metadata of a call of the instance `id`.
fn instance(id: &str) -> HeaderMap {
    let mut metadata = HeaderMap::new();
    let id = HeaderValue::from_str(id).expect("an id of ASCII");
    metadata.insert(METADATA_INSTANCE_ID, id);
    metadata
}

/// Calls `method` with `request`, as the instance [`INSTANCE`].
async fn call(
    connection: &Connection,
    method: &str,
    request: &impl Message,
) -> Result<Bytes, Status> {
    let request = request.encode_to_bytes();
    connection
        .invoke(method, request, instance(INSTANCE), None)
        .await
}

async fn handshake(connection: &Connection, id: &str) -> Result<HandshakeStatus, Status> {
    let request = HandshakeRequest {
        instance_id: id.into(),
        ..HandshakeRequest::default()
    };
    let response = connection
        .invoke(HANDSHAKE, request.encode_to_bytes(), HeaderMap::new(), None)
        .await?;
    let response = decode::<HandshakeResponse>(&response)?;
    Ok(response.status.as_known().unwrap_or_default())
}

async fn get_info(connection: &Connection, id: &str) -> Result<(), Status> {
    let request = GetInfoRequest::default().encode_to_bytes();
    connection
        .invoke(GET_INFO, request, instance(id), None)
        .await
        .map(drop)
}

async fn new_term(connection: &Connection, shard: i64, term: i64) -> Result<(), Status> {
    let request = NewTermRequest {
        namespace: DEFAULT_NAMESPACE.into(),
        shard,
        term,
        ..NewTermRequest::default()
    };
    call(connection, NEW_TERM, &request).await.map(drop)
}

async fn become_leader(connection: &Connection, shard: i64, term: i64) -> Result<(), Status> {
    let request = BecomeLeaderRequest {
        namespace: DEFAULT_NAMESPACE.into(),
        shard,
        term,
        replication_factor: 1,
        ..BecomeLeaderRequest::default()
    };
    call(connection, BECOME_LEADER, &request).await.map(drop)
}

async fn delete_shard(connection: &Connection, shard: i64, term: i64) -> Result<(), Status> {
    let request = DeleteShardRequest {
        namespace: DEFAULT_NAMESPACE.into(),
        shard,
        term,
        ..DeleteShardRequest::default()
    };
    call(connection, DELETE_SHARD, &request).await.map(drop)
}

/// The term and the status of `shard`, or the code of the refusal.
async fn status(connection: &Connection, shard: i64) -> Result<(i64, ServingStatus), Code> {
    let request = GetStatusRequest {
        shard,
        ..GetStatusRequest::default()
    };
    let response = call(connection, GET_STATUS, &request).await;
    let response = response.and_then(|response| decode::<GetStatusResponse>(&response));
    let response = response.map_err(|status| status.code())?;
    Ok((
        response.term,
        response.status.as_known().unwrap_or_default(),
    ))
}

/// Reads a key of `shard` on the public port.
async fn read(connection: &Connection, shard: i64) -> Result<(), Status> {
    let request = ReadRequest {
        shard: Some(shard),
        gets: vec![GetRequest {
            key: "k".into(),
            ..GetRequest::default()
        }],
        ..ReadRequest::default()
    };
    let stream = connection
        .new_stream(READ, RpcType::ServerStream, HeaderMap::new(), None)
        .await?;
    stream.send_msg(request.encode_to_bytes()).await?;
    stream.close_send();
    while stream.recv_msg().await?.is_some() {}
    Ok(())
}

/// The assignments of the default namespace, whose every shard has `leader`,
/// and which the clients of `public` may call.
fn assignments(leader: &str, public: &str) -> Bytes {
    let namespace = NamespaceShardsAssignment {
        assignments: (0..SHARDS)
            .map(|shard| ShardAssignment {
                shard,
                leader: leader.as_bytes().to_vec(),
                ..ShardAssignment::default()
            })
            .collect(),
        ..NamespaceShardsAssignment::default()
    };
    let assignments = ShardAssignments {
        namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
            .into_iter()
            .collect(),
        allowed_authorities: vec![public.as_bytes().to_vec()],
        ..ShardAssignments::default()
    };
    assignments.encode_to_bytes()
}

/// The leader of shard 0 in the first assignments that the server sends on
/// `connection`, to the public port.
async fn leader_of(connection: &Connection) -> String {
    let request = ShardAssignmentsRequest {
        namespace: DEFAULT_NAMESPACE.into(),
        ..ShardAssignmentsRequest::default()
    };
    let stream = connection
        .new_stream(
            GET_SHARD_ASSIGNMENTS,
            RpcType::ServerStream,
            HeaderMap::new(),
            None,
        )
        .await
        .expect("the call opens");
    let sent = stream.send_msg(request.encode_to_bytes()).await;
    sent.expect("the request goes");
    stream.close_send();
    let message = stream.recv_msg().await.expect("the server answers");
    let assignments = decode::<ShardAssignments>(&message.expect("the assignments"));
    let mut assignments = assignments.expect("assignments");
    let namespace = assignments
        .namespaces
        .remove(DEFAULT_NAMESPACE)
        .unwrap_or_default();
    let shard = namespace.assignments.into_iter().find(|a| a.shard == 0);
    String::from_utf8(shard.unwrap_or_default().leader).expect("a leader of UTF-8")
}

fn decode<M: Message + Default>(bytes: &[u8]) -> Result<M, Status> {
    M::decode_from_slice(bytes).map_err(|error| Status::new(Code::Internal, error.to_string()))
}
