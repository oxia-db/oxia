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

//! The tests start servers on ports of 127.0.0.1, and call them through h2,
//! from a runtime of compio's on the test's thread. The test closes a server
//! on another thread when it has calls to read meanwhile.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::fs::{self, File};
use std::future::pending;
use std::net::{Ipv4Addr, SocketAddr, TcpListener as StdListener};
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, ready};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use buffa::{Message, MessageView};
use bytes::Bytes;
use compio::net::TcpStream;
use compio_io::compat::AsyncStream;
use futures_io::AsyncBufRead;
use h2::RecvStream;
use h2::client::{ResponseFuture, SendRequest};
use http::HeaderMap;
use oxia_common::compare::Encoder;
use oxia_common::constant::{DEFAULT_NAMESPACE, ProtocolError};
use oxia_common::hash::xxh332;
use oxia_common::rpc::auth::{METADATA_AUTHORIZATION_KEY, PROVIDER_OIDC, TOKEN_PREFIX};
use oxia_common::rpc::client_pool::ClientPool;
use oxia_common::rpc::connection::{Dialed, Io};
use oxia_common::rpc::grpc::{Code, MessageDeframer, Status};
use oxia_common::security::{ClientTlsConfig, TlsError, TlsOptions};
use oxia_proto::grpc::health::v1::HealthCheckResponse;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::io::oxia::proto::v1::{
    CreateSessionRequest, GetRequest, GetRequestView, GetResponse, Int32HashRange,
    NamespaceShardsAssignment, ReadRequest as PbReadRequest, ReadResponse, ShardAssignment,
    ShardAssignments, ShardAssignmentsRequest, Status as PbStatus, WriteRequest as PbWriteRequest,
    WriteResponse,
};
use oxia_proto::replication::{
    AddFollowerRequest, AddFollowerResponse, BecomeLeaderRequest, BecomeLeaderResponse, EntryId,
    Feature, FreezeShardRequest, FreezeShardResponse, GetStatusRequest, GetStatusResponse,
    HandshakeResponse, HandshakeStatus, LogEntryView, NewTermOptions, NewTermRequest,
    NewTermResponse, RemoveObserverRequest, RemoveObserverResponse,
};
use oxia_runtime::{Node, Simulation};
use roble::sim::SimFs;
use rustix::io::Errno;
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::{Barrier, Semaphore};

use super::*;
use crate::controller::statemachine::apply_log_entry;
use crate::controller::statemachine::tests::write_entry;
use crate::db::kvstore::GetBuf;
use crate::db::tests::{put, puts};
use crate::db::{Db, NoOpCallback};
use crate::router::no_shard::tests::ok;
use crate::router::service::tests::{
    FakeShard, Task, answer, drop_call, expected, serving, serving_and_closing, start,
};
use crate::router::stream::ShardEnd;
use crate::rpc::rpc_provider::tests::FakeReplicationRpc;
use crate::tests::{OnDisk, output};
use crate::wal::{CommitOffsetProvider, INVALID_OFFSET, Wal};

/// The close goes in Go's order, each step on every core before the next one:
/// the health checks say NOT_SERVING and end; the table closes, and the ports,
/// which still serve, refuse the calls; each core closes its shards, which
/// ends the calls that they hold; and the ports close, which frees them.
#[test]
fn test_server_close_closes_in_go_order() {
    let _ports = ports();
    let dir = DataDir::new("close");
    // The close of each of the two shards, and the test
    let barrier = Arc::new(Barrier::new(3));
    let (held, mut holding) = unbounded_channel();
    let new_shards = {
        let barrier = Arc::clone(&barrier);
        move |_: &Runtime| holding_calls(held.clone(), Arc::clone(&barrier))
    };
    let server = Server::start(options(2, &dir), new_shards).unwrap();
    let (public_port, internal_port) = (server.public_port(), server.internal_port());
    let closed = Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, internal_port).await;
        bind(&client).await;
        let (watch, _send) = start(&client, WATCH, &[], &[b""]).await;
        let mut watch = Messages::of(watch).await;
        assert_eq!(watch.next().await, Some(health(ServingStatus::SERVING)));
        // The table places the first shard on the first core, the next on
        // the other
        let mut calls = Vec::new();
        for shard in [1, 2] {
            let (call, _send) = start(&client, NEW_TERM, &INSTANCE, &[&new_term(shard)]).await;
            assert_eq!(holding.recv().await, Some(i64::from(shard)));
            calls.push(call);
        }
        let closed = thread::spawn(move || server.close());
        assert_eq!(watch.next().await, Some(health(ServingStatus::NOT_SERVING)));
        assert_eq!(watch.end().await, "0");
        // Both shards close
        barrier.wait().await;
        let (refused, _send) = start(&client, NEW_TERM, &INSTANCE, &[&new_term(3)]).await;
        let unavailable = Status::from(ProtocolError::ResourceUnavailable);
        assert_eq!(answer(refused).await, expected(&[], &unavailable));
        barrier.wait().await;
        for call in calls {
            assert_eq!(answer(call).await, expected(&[], &closed_calls()));
        }
        closed
    });
    closed.unwrap().join().unwrap().unwrap();
    for port in [public_port, internal_port] {
        StdListener::bind((Ipv4Addr::LOCALHOST, port)).unwrap();
    }
}

/// The ports close as Go's do, the public one first, and each waits for the
/// calls left, as `GracefulStop` does: here a call that its shard keeps past
/// its close.
#[test]
fn test_server_close_waits_for_the_calls_left() {
    let _ports = ports();
    let dir = DataDir::new("left");
    let (held, mut holding) = unbounded_channel();
    let release = Arc::new(Semaphore::new(0));
    let new_shards = {
        let release = Arc::clone(&release);
        move |_: &Runtime| keeping_calls(held.clone(), Arc::clone(&release))
    };
    let server = Server::start(options(1, &dir), new_shards).unwrap();
    let (public_port, internal_port) = (server.public_port(), server.internal_port());
    let closed = Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, internal_port).await;
        bind(&client).await;
        let (call, _send) = start(&client, NEW_TERM, &INSTANCE, &[&new_term(1)]).await;
        holding.recv().await.unwrap();
        let closed = thread::spawn(move || server.close());
        // Once the shards have closed
        while TcpStream::connect((Ipv4Addr::LOCALHOST, public_port))
            .await
            .is_ok()
        {
            runtime.sleep(Duration::from_millis(1)).await;
        }
        release.add_permits(1);
        assert_eq!(answer(call).await, expected(&[], &closed_calls()));
        closed
    })
    .unwrap();
    closed.join().unwrap().unwrap();
}

/// What the shards of a core share closes once its ports have closed, as Go's
/// `Close` closes the `ReplicationRpcProvider` last.
#[test]
fn test_server_close_closes_what_the_shards_share_after_the_ports() {
    let _ports = ports();
    let dir = DataDir::new("shared");
    let port = Arc::new(Mutex::new(None));
    let (closed, mut closes) = unbounded_channel();
    let new_shards = {
        let port = Arc::clone(&port);
        move |_: &Runtime, _: &InstanceId, _: &Assignments| {
            let port = Arc::clone(&port);
            let closed = closed.clone();
            let close: CloseShared = Box::new(move || {
                Box::pin(async move {
                    let port = port.lock().unwrap().expect("the server started");
                    let free = StdListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok();
                    closed.send(free).unwrap();
                })
            });
            (serving(drop_call), Some(close))
        }
    };
    let server = start_cores(options(1, &dir), false, new_shards).unwrap();
    *port.lock().unwrap() = Some(server.public_port());
    assert!(closes.try_recv().is_err());
    server.close().unwrap();
    assert_eq!(closes.try_recv(), Ok(true));
    assert!(closes.try_recv().is_err());
}

/// A core that stops in the middle of the close stops the others, in the
/// middle of a step too: the close of the shard of the first core never ends,
/// and that of the other core panics.
#[test]
fn test_server_close_stops_every_core_once_one_stops() {
    let _ports = ports();
    let dir = DataDir::new("stop");
    let new_shards = |_: &Runtime| {
        serving_and_closing(drop_call, |shard| -> Task {
            if shard.id == 2 {
                panic!("the close of shard 2");
            }
            Box::pin(pending())
        })
    };
    let server = Server::start(options(2, &dir), new_shards).unwrap();
    let internal_port = server.internal_port();
    Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, internal_port).await;
        bind(&client).await;
        for shard in [1, 2] {
            let (call, _send) = start(&client, NEW_TERM, &INSTANCE, &[&new_term(shard)]).await;
            answer(call).await;
        }
    })
    .unwrap();
    let stopped = server.close().unwrap_err();
    assert_eq!(
        stopped.to_string(),
        "oxia-core-1 panicked: the close of shard 2"
    );
}

/// A task of a core that panics stops the server, which reports the panic:
/// that of the call of a shard, which opens the shard in its task, as the
/// server has one core.
#[test]
fn test_server_close_reports_the_panic_of_a_task() {
    let _ports = ports();
    let dir = DataDir::new("task");
    let new_shards = |_: &Runtime| serving(|shard, _| panic!("the call of shard {}", shard.id));
    let server = Server::start(options(1, &dir), new_shards).unwrap();
    let internal_port = server.internal_port();
    Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, internal_port).await;
        bind(&client).await;
        let (call, _send) = start(&client, NEW_TERM, &INSTANCE, &[&new_term(1)]).await;
        // The call ends UNKNOWN, then the core stops (grpc-compio's
        // HandlerPanics::Propagate): a client never sees it succeed
        let (messages, (status, _, _)) = answer(call).await;
        assert!(messages.is_empty());
        assert_eq!(status, "2");
    })
    .unwrap();
    let stopped = server.close().unwrap_err();
    assert_eq!(
        stopped.to_string(),
        "oxia-core-0 panicked: the call of shard 1"
    );
}

/// A core that panics stops the server, which reports the panic: that of the
/// core that makes a shard, as its inbox tells it to. The other core stops
/// then too, before the close.
#[test]
fn test_server_close_reports_the_panic_of_a_core() {
    let _ports = ports();
    let dir = DataDir::new("core");
    let (dropped, mut drops) = unbounded_channel();
    let new_shards = move |_: &Runtime| {
        // Dropped with the shards of its core, once the core has stopped
        let dropped = Dropped(dropped.clone());
        move |shard: i64, _: Entry<FakeShard>| -> FakeShard {
            let _dropped = &dropped;
            panic!("the shard {shard}")
        }
    };
    let server = Server::start(options(2, &dir), new_shards).unwrap();
    let internal_port = server.internal_port();
    Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, internal_port).await;
        bind(&client).await;
        let (call, _send) = start(&client, NEW_TERM, &INSTANCE, &[&new_term(1)]).await;
        assert!(call.await.is_err());
        for _ in 0..2 {
            drops.recv().await.unwrap();
        }
    })
    .unwrap();
    let stopped = server.close().unwrap_err();
    assert_eq!(stopped.to_string(), "oxia-core-0 panicked: the shard 1");
}

/// The public port checks the authority of a call as the options say, and by
/// default: before any assignments, the check refuses every call.
#[test]
fn test_server_start_checks_the_authority_as_its_options_say() {
    let _ports = ports();
    let dir = DataDir::new("authority");
    let not_initialized = Status::from(ProtocolError::NotInitialized);
    let not_leader = Status::from(ProtocolError::NodeIsNotLeader);
    for (validation, status) in [(None, not_initialized), (Some(false), not_leader)] {
        let mut options = options(1, &dir);
        options.feature_flags.authority_validation = validation;
        let server = Server::start(options, |_: &Runtime| serving(drop_call)).unwrap();
        let public_port = server.public_port();
        Runtime::block_on_compio(|runtime| async move {
            let client = connect(&runtime, public_port).await;
            let (call, _send) = start(&client, READ, &[], &[b"\x08\x05"]).await;
            assert_eq!(answer(call).await, expected(&[], &status), "{validation:?}");
        })
        .unwrap();
        server.close().unwrap();
    }
}

/// A server starts bound to the instance of its `MANIFEST`: the calls of the
/// cluster reach the shards on every core without a handshake.
#[test]
fn test_server_start_binds_the_cores_to_the_instance_of_the_manifest() {
    let _ports = ports();
    let dir = DataDir::new("manifest");
    Runtime::block_on_compio(|_| async {
        let mut manifest = Manifest::open(FileFs, &dir.0).await.unwrap();
        assert!(manifest.set_instance_id("cluster-a").await.unwrap());
    })
    .unwrap();
    let new_shards = |_: &Runtime| serving(|_, end| end.close(ok()));
    let server = Server::start(options(2, &dir), new_shards).unwrap();
    let internal_port = server.internal_port();
    Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, internal_port).await;
        // A shard on each core
        for shard in [1, 2] {
            let (call, _send) = start(&client, NEW_TERM, &INSTANCE, &[&new_term(shard)]).await;
            assert_eq!(answer(call).await, expected(&[], &ok()));
        }
    })
    .unwrap();
    server.close().unwrap();
}

/// The start fails with the address of the public port, which another socket
/// has, and frees the internal one as it returns. Go waits for it: a gRPC
/// server stopped before it served closes its listener later.
#[test]
fn test_server_start_releases_what_it_started_on_error() {
    let _ports = ports();
    let dir = DataDir::new("release");
    let public = StdListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let public_address = public.local_addr().unwrap().to_string();
    // Picked up front, to check that the start frees it
    let internal = StdListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let internal_address = internal.local_addr().unwrap();
    drop(internal);
    let mut options = options(2, &dir);
    options
        .server
        .public
        .bind_address
        .clone_from(&public_address);
    options.server.internal.bind_address = internal_address.to_string();
    let error = Server::start(options.clone(), |_: &Runtime| serving(drop_call)).unwrap_err();
    let failed = format!("failed to start the public gRPC server on {public_address}: ");
    assert!(error.to_string().starts_with(&failed), "{error}");
    drop(StdListener::bind(internal_address).unwrap());
    // A retry binds the same internal address and opens the same directory
    options.server.public.bind_address = "127.0.0.1:0".to_owned();
    let server = Server::start(options, |_: &Runtime| serving(drop_call)).unwrap();
    assert_eq!(server.internal_port(), internal_address.port());
    server.close().unwrap();
}

/// The start fails with a TLS of the internal or the public port, or of the
/// metrics, that can't be configured, or with the address of the internal port
/// or of the metrics, which another socket has, and releases what it started: a
/// retry opens the same directory.
#[test]
fn test_server_start_releases_what_it_started_on_startup_error() {
    let _ports = ports();
    let dir = DataDir::new("startup");
    let invalid_tls = TlsOptions {
        enabled: Some(true),
        ..TlsOptions::default()
    };
    for (name, set) in [("internal", true), ("public", false)] {
        let mut invalid = options(1, &dir);
        match set {
            true => invalid.server.internal.tls = invalid_tls.clone(),
            false => invalid.server.public.tls = invalid_tls.clone(),
        }
        let error = Server::start(invalid, |_: &Runtime| serving(drop_call)).unwrap_err();
        let invalid = matches!(error, StartError::Tls(TlsError::InvalidTlsCertFile));
        assert!(invalid, "{name} tls: {error}");
        let server = Server::start(options(1, &dir), |_: &Runtime| serving(drop_call)).unwrap();
        server.close().unwrap();
    }
    let internal = StdListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let internal_address = internal.local_addr().unwrap().to_string();
    let mut bound = options(1, &dir);
    bound
        .server
        .internal
        .bind_address
        .clone_from(&internal_address);
    let error = Server::start(bound.clone(), |_: &Runtime| serving(drop_call)).unwrap_err();
    let failed = format!("failed to start the internal gRPC server on {internal_address}: ");
    assert!(error.to_string().starts_with(&failed), "{error}");
    bound.server.internal.bind_address = "127.0.0.1:0".to_owned();
    let server = Server::start(bound, |_: &Runtime| serving(drop_call)).unwrap();
    server.close().unwrap();
    let mut invalid = options(1, &dir);
    invalid.observability.metric.tls = invalid_tls;
    let error = Server::start(invalid, |_: &Runtime| serving(drop_call)).unwrap_err();
    let invalid = matches!(error, StartError::Tls(TlsError::InvalidTlsCertFile));
    assert!(invalid, "metric tls: {error}");
    let server = Server::start(options(1, &dir), |_: &Runtime| serving(drop_call)).unwrap();
    server.close().unwrap();
    let metrics = StdListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let metrics_address = metrics.local_addr().unwrap().to_string();
    let mut invalid = options(1, &dir);
    invalid
        .observability
        .metric
        .bind_address
        .clone_from(&metrics_address);
    let error = Server::start(invalid, |_: &Runtime| serving(drop_call)).unwrap_err();
    let failed = format!("failed to start the metrics server on {metrics_address}: ");
    assert!(error.to_string().starts_with(&failed), "{error}");
    let server = Server::start(options(1, &dir), |_: &Runtime| serving(drop_call)).unwrap();
    server.close().unwrap();
}

/// The server serves its metrics on the port of its options, as Go's `New`,
/// and not when they are disabled.
#[test]
fn test_server_new_serves_its_metrics() {
    let _ports = ports();
    let dir = DataDir::new("metrics");
    let server = Server::try_new(options(1, &dir)).unwrap();
    let port = server.metrics.as_ref().unwrap().port();

    let response = get_metrics(port);

    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
    let body = response.split_once("\r\n\r\n").unwrap().1;
    assert_eq!(&body[..7], "# HELP ");
    server.close().unwrap();
    let refused = std::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap_err();
    assert_eq!(refused.kind(), io::ErrorKind::ConnectionRefused);

    let mut disabled = options(1, &dir);
    disabled.observability.metric.enabled = Some(false);
    let server = Server::try_new(disabled).unwrap();
    assert!(server.metrics.is_none());
    server.close().unwrap();
}

/// A negative interval of the checksums turns them off, as in Go.
#[test]
fn test_server_new_without_the_checksums() {
    let _ports = ports();
    let dir = DataDir::new("no-checksums");
    let mut options = options(1, &dir);
    options.scheduler.checksum.interval = oxia_common::option::Duration::from_secs(-1);
    let server = Server::try_new(options).unwrap();
    server.close().unwrap();
}

/// The start fails when the `MANIFEST` can't be opened: its directory can't be
/// made under a file.
#[test]
fn test_server_start_fails_without_its_manifest() {
    let dir = DataDir::new("file");
    fs::create_dir_all(&dir.0).unwrap();
    let file = dir.0.join("file");
    fs::write(&file, b"").unwrap();
    let mut options = options(1, &dir);
    options.storage.database.dir = file.join("db");
    let error = Server::start(options, |_: &Runtime| serving(drop_call)).unwrap_err();
    assert!(matches!(error, StartError::Manifest(_)), "{error}");
}

#[test]
fn test_server_start_on_runs_on_its_host() {
    let simulation = Simulation::new(1);
    let runtime = simulation.runtime();
    let network = Rc::new(Network::default());
    simulation.block_on(async {
        let leader_host = TestHost::new(&network, simulation.node());
        let follower_host = TestHost::new(&network, simulation.node());
        let leader = Server::start_on(&leader_host, host_options(2))
            .await
            .unwrap();
        let follower = Server::start_on(&follower_host, host_options(2))
            .await
            .unwrap();
        assert_ne!(leader.internal_port(), follower.internal_port());
        assert_ne!(leader.public_port(), leader.internal_port());
        let follower_address = format!("127.0.0.1:{}", follower.internal_port());
        let leader_client = network.client(&runtime, leader.internal_port()).await;
        let follower_client = network.client(&runtime, follower.internal_port()).await;
        bind(&leader_client).await;
        bind(&follower_client).await;

        let head: NewTermResponse =
            coordinate(&follower_client, NEW_TERM, &new_term_request(1)).await;
        let _: NewTermResponse = coordinate(&leader_client, NEW_TERM, &new_term_request(1)).await;
        let become_leader = BecomeLeaderRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: 0,
            term: 1,
            replication_factor: 2,
            follower_maps: [(
                follower_address.clone(),
                head.head_entry_id.into_option().unwrap(),
            )]
            .into_iter()
            .collect(),
            ..BecomeLeaderRequest::default()
        };
        let _: BecomeLeaderResponse =
            coordinate(&leader_client, BECOME_LEADER, &become_leader).await;
        let assignment = ShardAssignment {
            shard: 0,
            leader: format!("127.0.0.1:{}", leader.public_port()).into_bytes(),
            ..ShardAssignment::default()
        };
        let namespace = NamespaceShardsAssignment {
            assignments: vec![assignment],
            ..NamespaceShardsAssignment::default()
        };
        let assignments = ShardAssignments {
            namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
                .into_iter()
                .collect(),
            ..ShardAssignments::default()
        };
        let assignments = assignments.encode_to_vec();
        let messages: [&[u8]; 1] = [&assignments];
        let (pushed, _push) =
            start(&leader_client, PUSH_SHARD_ASSIGNMENTS, &INSTANCE, &messages).await;
        let (_, (code, message, _)) = answer(pushed).await;
        assert_eq!(code, "0", "{message}");
        let public_client = network.client(&runtime, leader.public_port()).await;
        let write = PbWriteRequest {
            puts: vec![put("key", "value")],
            ..PbWriteRequest::default()
        };
        let headers = [("shard-id", "0"), ("namespace", DEFAULT_NAMESPACE)];
        let messages: [&[u8]; 1] = [&write.encode_to_vec()];
        let (call, _send) = start(&public_client, WRITE_STREAM, &headers, &messages).await;
        let (messages, (code, message, _)) = answer(call).await;
        assert_eq!((code.as_str(), messages.len()), ("0", 1), "{message}");
        let status = GetStatusRequest {
            shard: 0,
            ..GetStatusRequest::default()
        };
        let status: GetStatusResponse = coordinate(&leader_client, GET_STATUS, &status).await;
        assert_eq!(status.commit_offset, 0);
        assert!(network.dials.borrow().contains(&follower_address));
        drop((leader_client, follower_client, public_client));
        leader.close().await;
        follower.close().await;
    });
    assert!(
        TestHost::manifest_written(&network),
        "each server wrote its MANIFEST on its disk"
    );
}

#[test]
fn test_server_start_on_refuses_authentication_on_a_port() {
    let simulation = Simulation::new(1);
    let network = Rc::new(Network::default());
    let host = TestHost::new(&network, simulation.node());
    let mut options = host_options(1);
    options.server.internal.auth.provider = PROVIDER_OIDC.to_owned();
    let error = simulation
        .block_on(Server::start_on(&host, options))
        .unwrap_err();
    assert!(matches!(error, StartError::Unsupported(_)), "{error}");
    assert_eq!(
        error.to_string(),
        "a host doesn't serve TLS or authentication on a port"
    );
}

#[test]
fn test_server_start_on_fails_as_its_host() {
    let simulation = Simulation::new(1);
    let network = Rc::new(Network::default());
    let host = TestHost::new(&network, simulation.node());
    let mut options = host_options(1);
    options.server.public.bind_address = "refused:0".to_owned();
    let error = simulation
        .block_on(Server::start_on(&host, options))
        .unwrap_err();
    assert!(matches!(error, StartError::Bind(_)), "{error}");

    let host = TestHost::new(&network, simulation.node());
    host.fs.fail_at(1);
    let error = simulation
        .block_on(Server::start_on(&host, host_options(1)))
        .unwrap_err();
    assert!(matches!(error, StartError::Snapshots(_)), "{error}");
}

#[test]
fn test_server_start_on_fails_when_its_cores_crash() {
    let simulation = Simulation::new(1);
    let network = Rc::new(Network::default());
    let mut host = TestHost::new(&network, simulation.node());
    let cores = simulation.node();
    cores.crash();
    host.cores = Some(cores);
    let error = simulation
        .block_on(Server::start_on(&host, host_options(1)))
        .unwrap_err();
    assert!(matches!(error, StartError::Stopped), "{error}");
    assert_eq!(error.to_string(), "a core stopped as the server started");
}

/// The start fills the defaults, as Go's `New`: the database goes in
/// `./data/db`. It runs in a process of its own, as it changes the current
/// directory.
#[test]
fn test_server_start_fills_the_defaults() {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let mut options = Options::default();
        options.server.cores = 1;
        options.server.public.bind_address = "127.0.0.1:0".to_owned();
        options.server.internal.bind_address = "127.0.0.1:0".to_owned();
        let server = Server::start(options, |_: &Runtime| serving(drop_call)).unwrap();
        server.close().unwrap();
        assert!(Path::new("data/db/MANIFEST").exists());
        return;
    }
    let dir = DataDir::for_child("defaults");
    fs::create_dir(&dir.0).unwrap();
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::test_server_start_fills_the_defaults");
    let output = output(
        Command::new(std::env::current_exe().unwrap())
            .args([name.as_str(), "--exact"])
            .env(CHILD, "1")
            .current_dir(&dir.0),
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
}

/// The start refuses a WAL in the directory of the database, before it
/// writes anything, the `MANIFEST` included.
#[test]
fn test_server_start_rejects_same_wal_and_data_dir() {
    let dir = DataDir::new("same-dir");
    let mut options = options(1, &dir);
    options.storage.wal.dir.clone_from(&dir.0);

    let error = Server::start(options, |_: &Runtime| serving(drop_call)).unwrap_err();

    assert!(matches!(error, StartError::Options(_)), "{error:?}");
    assert!(
        error.to_string().contains("are the same directory"),
        "{error}"
    );
    assert!(!dir.0.exists());
}

/// The start removes the snapshots that a previous run left, as Go's factory
/// does, and fails when it can't.
#[test]
fn test_server_new_fails_when_snapshots_cannot_be_removed() {
    let dir = DataDir::new("snapshots");
    fs::create_dir_all(&dir.0).unwrap();
    fs::write(dir.0.join("snapshots"), b"not a directory").unwrap();

    let error = Server::try_new(options(1, &dir)).unwrap_err();

    assert!(matches!(error, StartError::Snapshots(_)), "{error:?}");
    assert!(
        error
            .to_string()
            .starts_with("failed to delete database snapshots"),
        "{error}"
    );
}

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
        seed_shard(&leader_dir, APPLIED + 1..=HEAD, APPLIED);
        seed_shard(&follower_dir, 0..=follower_head, follower_head);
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
            let (db, wal) = open_shard(&runtime, &follower_dir, Encoder::Hierarchical).await;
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
fn test_server_split_as_the_coordinator_drives_it() {
    const PARENT: i64 = 0;
    const CHILDREN: [i64; 2] = [1, 2];
    let _ports = ports();
    let dirs = ["split-parent", "split-left", "split-right"].map(DataDir::new);
    seed_shard(&dirs[0], 0..=9, 9);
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
/// A server that leads a shard, with a follower behind the first entry of its
/// log, and takes a write and a session through its public port, serves Go's
/// metrics of it all on `/metrics`: those of the gRPC calls, of the log, of
/// the database and of its store, roble's, of the leader, of its follower and
/// of the snapshot it sends it, of the checksums, of the sessions, of the
/// controllers and of the clients of the assignments, and the target's.
#[test]
fn test_server_serves_the_go_metrics() {
    // The leader's database holds the entries up to 9, and its log the
    // entries 10 and 11 alone: the follower gets a snapshot
    const APPLIED: i64 = 9;
    const HEAD: i64 = 11;
    let _ports = ports();
    let leader_dir = DataDir::new("go-metrics-leader");
    let follower_dir = DataDir::new("go-metrics-follower");
    seed_shard(&leader_dir, APPLIED + 1..=HEAD, APPLIED);
    bind_instance(&follower_dir);
    let mut options = options(1, &leader_dir);
    // The client of the test calls the authority `a:1`
    options.feature_flags.authority_validation = Some(false);
    let server = Server::try_new(options).unwrap();
    let follower = Server::try_new(self::options(1, &follower_dir)).unwrap();
    let follower_address = format!("127.0.0.1:{}", follower.internal_port());
    let (internal, public) = (server.internal_port(), server.public_port());
    let follower_port = follower.internal_port();
    let metrics_port = server.metrics.as_ref().unwrap().port();
    let follower_label = format!("follower=\"127.0.0.1:{follower_port}\"");
    let acked_by = follower_label.clone();
    let text = Runtime::block_on_compio(|runtime| async move {
        let coordinator = connect(&runtime, internal).await;
        let follower = connect(&runtime, follower_port).await;
        let head: NewTermResponse = coordinate(&follower, NEW_TERM, &new_term_request(1)).await;
        let _: NewTermResponse = coordinate(&coordinator, NEW_TERM, &new_term_request(1)).await;
        let become_leader = BecomeLeaderRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: 0,
            term: 1,
            replication_factor: 2,
            follower_maps: [(follower_address, head.head_entry_id.into_option().unwrap())]
                .into_iter()
                .collect(),
            // Enabled by the first entry of the term, a control request
            features_supported: vec![Feature::FEATURE_DB_CHECKSUM.into()],
            ..BecomeLeaderRequest::default()
        };
        let _: BecomeLeaderResponse = coordinate(&coordinator, BECOME_LEADER, &become_leader).await;
        let leader = ShardAssignment {
            shard: 0,
            leader: format!("127.0.0.1:{public}").into_bytes(),
            ..ShardAssignment::default()
        };
        let namespace = NamespaceShardsAssignment {
            assignments: vec![leader],
            ..NamespaceShardsAssignment::default()
        };
        let assignments = ShardAssignments {
            namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
                .into_iter()
                .collect(),
            ..ShardAssignments::default()
        };
        let assignments = assignments.encode_to_vec();
        let messages: [&[u8]; 1] = [&assignments];
        let (pushed, _send) =
            start(&coordinator, PUSH_SHARD_ASSIGNMENTS, &INSTANCE, &messages).await;
        let (_, (code, message, _)) = answer(pushed).await;
        assert_eq!(code, "0", "{message}");
        let client = connect(&runtime, public).await;
        let write = PbWriteRequest {
            puts: vec![put("key", "value")],
            ..PbWriteRequest::default()
        };
        let headers = [("shard-id", "0"), ("namespace", DEFAULT_NAMESPACE)];
        let (call, _send) = start(&client, WRITE_STREAM, &headers, &[&write.encode_to_vec()]).await;
        let (messages, (code, message, _)) = answer(call).await;
        assert_eq!(code, "0", "{message}");
        assert_eq!(messages.len(), 1);
        let session = CreateSessionRequest {
            shard: 0,
            session_timeout_ms: 5_000,
            client_identity: "go-metrics".into(),
            ..CreateSessionRequest::default()
        };
        let (call, _send) = start(&client, CREATE_SESSION, &[], &[&session.encode_to_vec()]).await;
        let (_, (code, message, _)) = answer(call).await;
        assert_eq!(code, "0", "{message}");
        // A client of the assignments, which stays while the metrics are read
        let request = ShardAssignmentsRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            ..ShardAssignmentsRequest::default()
        };
        let (call, _assignments) = start(
            &client,
            GET_SHARD_ASSIGNMENTS,
            &[],
            &[&request.encode_to_vec()],
        )
        .await;
        let mut assignments = Messages::of(call).await;
        assignments.next().await.unwrap();

        // The follower acknowledges the entries once it installed the snapshot,
        // and both apply the request that enabled the checksums
        for _ in 0..1000 {
            let response = get_metrics(metrics_port);
            let text = response.split_once("\r\n\r\n").unwrap().1.to_owned();
            let acked = value(
                &text,
                "oxia_server_follower_ack_offset_count",
                &[acked_by.as_str()],
            );
            let checksum = value(&text, "oxia_dataserver_wal_checksum_count", &[]);
            if acked.is_some_and(|acked| acked > HEAD as f64) && checksum.is_some() {
                return text;
            }
            runtime.sleep(Duration::from_millis(10)).await;
        }
        panic!("the follower never acknowledged the entries, or no checksum came");
    })
    .unwrap();

    for (name, kind) in [
        ("grpc_server_started_total", "counter"),
        ("grpc_server_handled_total", "counter"),
        ("grpc_server_msg_received_total", "counter"),
        ("grpc_server_msg_sent_total", "counter"),
        ("oxia_server_wal_append_bytes_total", "counter"),
        ("oxia_server_wal_append_latency_seconds", "histogram"),
        ("oxia_server_wal_sync_latency_seconds", "histogram"),
        ("oxia_server_wal_read_bytes_total", "counter"),
        ("oxia_server_wal_trim_count_total", "counter"),
        ("oxia_server_wal_write_errors_count_total", "counter"),
        ("oxia_server_wal_entries_count", "gauge"),
        ("oxia_server_db_puts_count_total", "counter"),
        ("oxia_server_db_lists_count_total", "counter"),
        ("oxia_server_db_batch_write_latency_seconds", "histogram"),
        ("oxia_server_kv_write_ops_count_total", "counter"),
        ("oxia_server_kv_batch_commit_latency_seconds", "histogram"),
        ("oxia_server_kv_batch_size_bytes", "histogram"),
        ("oxia_server_kv_batch_count", "histogram"),
        ("oxia_server_leader_write_latency_seconds", "histogram"),
        ("oxia_server_leader_head_offset", "gauge"),
        ("oxia_server_leader_commit_offset", "gauge"),
        ("oxia_server_follower_ack_offset_count", "gauge"),
        ("oxia_server_follower_write_latency_seconds", "histogram"),
        ("oxia_dataserver_db_checksum_count", "gauge"),
        ("oxia_dataserver_wal_checksum_count", "gauge"),
        ("oxia_server_snapshots_started_count_total", "counter"),
        ("oxia_server_snapshots_completed_count_total", "counter"),
        ("oxia_server_snapshots_failed_count_total", "counter"),
        ("oxia_server_snapshots_sent_bytes_total", "counter"),
        ("oxia_server_snapshots_transfer_time_seconds", "histogram"),
        ("oxia_server_sessions_created_count_total", "counter"),
        ("oxia_server_sessions_closed_count_total", "counter"),
        ("oxia_server_sessions_expired_count_total", "counter"),
        ("oxia_server_session_active_count", "gauge"),
        ("oxia_server_leaders_count", "gauge"),
        ("oxia_server_followers_count", "gauge"),
        (
            "oxia_server_shards_assignments_active_clients_count",
            "gauge",
        ),
        ("target_info", "gauge"),
    ] {
        assert!(
            text.contains(&format!("\n# TYPE {name} {kind}\n")),
            "{name}\n{text}"
        );
    }
    let write_stream = [
        "grpc_code=\"OK\"",
        "grpc_method=\"WriteStream\"",
        "grpc_service=\"io.oxia.proto.v1.OxiaClient\"",
        "grpc_type=\"bidi_stream\"",
    ];
    let shard = ["oxia_namespace=\"default\"", "shard=\"0\""];
    for (name, labels, at_least) in [
        ("grpc_server_handled_total", &write_stream[..], 1.0),
        ("oxia_server_db_puts_count_total", &shard[..], 1.0),
        ("oxia_server_leader_head_offset", &shard[..], HEAD as f64),
        ("oxia_server_leader_commit_offset", &shard[..], HEAD as f64),
        (
            "oxia_server_follower_ack_offset_count",
            &[follower_label.as_str(), "shard=\"0\""][..],
            HEAD as f64,
        ),
        ("oxia_server_snapshots_completed_count_total", &[][..], 1.0),
        ("oxia_server_sessions_created_count_total", &shard[..], 1.0),
        ("oxia_server_session_active_count", &shard[..], 1.0),
        ("oxia_server_leaders_count", &[][..], 1.0),
        ("oxia_server_followers_count", &[][..], 1.0),
        (
            "oxia_server_shards_assignments_active_clients_count",
            &[][..],
            1.0,
        ),
    ] {
        let found = value(&text, name, labels);
        assert!(
            found.is_some_and(|found| found >= at_least),
            "{name}: {found:?}"
        );
    }
    let roble = text.lines().any(|line| {
        line.starts_with("# TYPE ") && !line.contains(" oxia_") && !line.contains(" grpc_")
    });
    assert!(roble, "no metric of roble's:\n{text}");
    server.close().unwrap();
    follower.close().unwrap();
}

/// The ports serve TLS with the options of each, as Go's servers do: a client
/// of TLS calls the health service of both, and a client without TLS can't
/// call.
#[test]
fn test_server_start_serves_tls() {
    let _ports = ports();
    let dir = DataDir::new("security");
    let files = dir.0.join("security");
    fs::create_dir_all(&files).unwrap();
    let write = |name: &str, contents: String| {
        let path = files.join(name);
        fs::write(&path, contents).unwrap();
        path.to_str().unwrap().to_owned()
    };
    let key = rcgen::KeyPair::generate().unwrap();
    let params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    let tls = TlsOptions {
        cert_file: write("cert.pem", params.self_signed(&key).unwrap().pem()),
        key_file: write("key.pem", key.serialize_pem()),
        ..TlsOptions::default()
    };
    let mut options = options(2, &dir);
    options.server.public.tls = tls.clone();
    options.server.internal.tls = tls;
    let server = Server::start(options, |_: &Runtime| serving(drop_call)).unwrap();
    let (public_port, internal_port) = (server.public_port(), server.internal_port());
    Runtime::block_on_compio(|runtime| async move {
        let client = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            ..TlsOptions::default()
        };
        let pool = ClientPool::new(&runtime, client.try_into_client_tls_conf().unwrap(), None);
        let plain = ClientPool::new(&runtime, None, None);
        let check = |pool: &ClientPool, port: u16| {
            let connection = pool.health_rpc(&format!("127.0.0.1:{port}")).unwrap();
            async move {
                let timeout = Some(Duration::from_secs(10));
                let request = Bytes::new();
                connection
                    .invoke(HEALTH_CHECK, request, HeaderMap::new(), timeout)
                    .await
            }
        };

        for port in [public_port, internal_port] {
            let response = check(&pool, port).await.unwrap();
            assert_eq!(response, health(ServingStatus::SERVING));
            let status = check(&plain, port).await.unwrap_err();
            assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        }
        pool.close();
        plain.close();
    })
    .unwrap();
    server.close().unwrap();
}

/// The ports check the token of each call with the provider of their options,
/// as Go's `TestNewStandaloneAuthenticatesPublicRequests`: the public port
/// refuses a call without a token, or with one that its issuer didn't sign,
/// and serves one with a valid token; the internal port, without
/// authentication, serves a call without one.
#[test]
fn test_server_start_authenticates_public_requests() {
    let _ports = ports();
    let dir = DataDir::new("authentication");
    fs::create_dir_all(&dir.0).unwrap();
    let issuer = "https://issuer.example.com";
    let generate = || rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
    let signing = generate();
    let key_file = dir.0.join("token-key.pem");
    fs::write(&key_file, signing.public_key_pem()).unwrap();
    let params = serde_json::json!({
        "issuers": {issuer: {"allowedAudiences": "oxia", "staticKeyFile": key_file}},
    });
    let mut options = options(2, &dir);
    options.server.public.auth = AuthOptions {
        provider: PROVIDER_OIDC.to_owned(),
        provider_params: params.to_string(),
        ..AuthOptions::default()
    };
    let server = Server::start(options, |_: &Runtime| serving(drop_call)).unwrap();
    let (public_port, internal_port) = (server.public_port(), server.internal_port());
    let sign = |key: &rcgen::KeyPair| {
        let expiry = SystemTime::now() + Duration::from_secs(3600);
        let expiry = expiry.duration_since(UNIX_EPOCH).unwrap().as_secs();
        let claims =
            serde_json::json!({"iss": issuer, "aud": "oxia", "sub": "user", "exp": expiry});
        let key = jsonwebtoken::EncodingKey::from_ed_pem(key.serialize_pem().as_bytes()).unwrap();
        let header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::EdDSA);
        jsonwebtoken::encode(&header, &claims, &key).unwrap()
    };
    let valid = sign(&signing);
    let forged = sign(&generate());
    Runtime::block_on_compio(|runtime| async move {
        let pool = ClientPool::new(&runtime, None, None);
        let check = |port: u16, token: Option<&str>| {
            let connection = pool.health_rpc(&format!("127.0.0.1:{port}")).unwrap();
            let mut metadata = HeaderMap::new();
            if let Some(token) = token {
                let value = format!("{TOKEN_PREFIX}{token}").parse().unwrap();
                metadata.insert(METADATA_AUTHORIZATION_KEY, value);
            }
            async move {
                let timeout = Some(Duration::from_secs(10));
                connection
                    .invoke(HEALTH_CHECK, Bytes::new(), metadata, timeout)
                    .await
            }
        };

        let status = check(public_port, None).await.unwrap_err();
        assert_eq!(status.code(), Code::Unauthenticated, "{status:?}");
        assert_eq!(status.message(), "unauthenticated: empty token");
        let status = check(public_port, Some(&forged)).await.unwrap_err();
        assert_eq!(status.code(), Code::Unauthenticated, "{status:?}");
        let response = check(public_port, Some(&valid)).await.unwrap();
        assert_eq!(response, health(ServingStatus::SERVING));
        let response = check(internal_port, None).await.unwrap();
        assert_eq!(response, health(ServingStatus::SERVING));
        pool.close();
    })
    .unwrap();
    server.close().unwrap();
}

/// The authentication of a port that can't be configured fails the start, on
/// either port, as Go's `StartGrpcServer` refuses it: a provider that Oxia
/// doesn't have, or none, and OIDC parameters that are refused. What the
/// start started has ended, and its ports are free.
#[test]
fn test_server_start_rejects_invalid_auth_options() {
    let _ports = ports();
    let dir = DataDir::new("auth-options");
    /// What a case sets in the options.
    type Set = fn(&mut Options);
    let not_implemented: [Set; 2] = [
        |o| o.server.public.auth.provider = "ldap".to_owned(),
        |o| o.server.internal.auth.enabled = Some(true),
    ];
    for set in not_implemented {
        let mut options = options(1, &dir);
        set(&mut options);

        let error = Server::start(options.clone(), |_: &Runtime| serving(drop_call)).unwrap_err();

        assert!(
            matches!(error, StartError::Auth(ProviderError::NotImplemented)),
            "{error}"
        );
        assert_eq!(
            error.to_string(),
            "not implemented: authentication provider"
        );
        let error = Server::try_new(options).unwrap_err();
        assert!(matches!(error, StartError::Auth(_)), "{error}");
    }
    let mut oidc = options(1, &dir);
    oidc.server.public.auth.provider = PROVIDER_OIDC.to_owned();
    oidc.server.public.auth.provider_params = "{}".to_owned();
    let error = Server::start(oidc, |_: &Runtime| serving(drop_call)).unwrap_err();
    assert!(
        matches!(error, StartError::Auth(ProviderError::Oidc(_))),
        "{error}"
    );
    assert_eq!(error.to_string(), "empty issuer URL: invalid argument");

    let server = Server::start(options(1, &dir), |_: &Runtime| serving(drop_call)).unwrap();
    server.close().unwrap();
}

#[test]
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

/// The TLS of the replication that can't be configured fails the start, as
/// Go's `NewReplicationRpcProvider` does.
#[test]
fn test_server_new_rejects_invalid_replication_tls() {
    let dir = DataDir::new("replication-tls");
    let mut options = options(1, &dir);
    options.replication.tls = TlsOptions {
        enabled: Some(true),
        min_version: 0x0301,
        ..TlsOptions::default()
    };

    let error = Server::try_new(options).unwrap_err();

    assert!(
        matches!(
            error,
            StartError::Tls(TlsError::MinVersionBelowTls12(0x0301))
        ),
        "{error}"
    );
}

#[test]
fn test_server_new_fails_without_the_replication_ca() {
    let dir = DataDir::new("replication-ca");
    let mut options = options(1, &dir);
    options.replication.tls = TlsOptions {
        enabled: Some(true),
        trusted_ca_file: dir.0.join("missing-ca.pem").display().to_string(),
        ..TlsOptions::default()
    };

    let error = Server::try_new(options).unwrap_err();

    assert!(
        matches!(
            &error,
            StartError::Tls(TlsError::Read { source, .. })
                if source.kind() == std::io::ErrorKind::NotFound
        ),
        "{error}"
    );
}

#[test]
fn test_server_new_fails_when_the_database_dir_is_under_a_file() {
    let dir = DataDir::new("database-under-file");
    fs::create_dir_all(&dir.0).unwrap();
    let file = dir.0.join("file");
    fs::write(&file, b"").unwrap();
    let mut options = options(1, &dir);
    options.storage.database.dir = file.join("db");

    let error = Server::try_new(options).unwrap_err();

    assert!(matches!(error, StartError::Snapshots(_)), "{error:?}");
}

#[test]
fn test_server_start_does_not_authenticate_internal_requests_by_default() {
    let _ports = ports();
    let dir = DataDir::new("internal-auth");
    let server = Server::start(options(1, &dir), |_: &Runtime| serving(drop_call)).unwrap();
    let port = server.internal_port();
    Runtime::block_on_compio(|runtime| async move {
        let client = connect(&runtime, port).await;
        let (call, _send) = start(&client, HANDSHAKE, &[], &[b"\x0a\x09cluster-a"]).await;
        let (messages, (code, ..)) = answer(call).await;
        assert_eq!(code, "0");
        let response = HandshakeResponse::decode_from_slice(&messages[0]).unwrap();
        assert_eq!(response.status, HandshakeStatus::HANDSHAKE_STATUS_BOUND);
    })
    .unwrap();
    server.close().unwrap();
}

/// As Go's, but from the level `error`, and back to it: the logger is the
/// process's, which the other tests log to.
#[test]
fn test_server_reconfigures_log_level() {
    let _ports = ports();
    let dir = DataDir::new("reconfigure");
    let options = options(1, &dir);
    oxia_common::logging::configure_logger(tracing::Level::ERROR, false);
    let (publish, watch) = tokio::sync::watch::channel(options.clone());
    let server = Server::try_new_with_options_watch(watch).unwrap();
    assert!(!tracing::enabled!(tracing::Level::DEBUG));
    let publish_log_level = |level: &str| {
        let mut updated = options.clone();
        level.clone_into(&mut updated.observability.log.level);
        publish.send(updated).unwrap();
    };
    let eventually = |enabled: bool| {
        for _ in 0..1000 {
            if tracing::enabled!(tracing::Level::DEBUG) == enabled {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("the level of the logs didn't change");
    };

    publish_log_level("debug");
    eventually(true);
    publish_log_level("DEBUG");
    thread::sleep(Duration::from_millis(100));
    assert!(tracing::enabled!(tracing::Level::DEBUG));
    publish_log_level("error");
    eventually(false);
    server.close().unwrap();
}

/// The start fails when a core panics as it starts, once the cores that
/// started have ended.
#[test]
fn test_server_start_fails_when_a_core_panics() {
    let _ports = ports();
    let dir = DataDir::new("panic");
    let new_shards =
        |_: &Runtime| -> fn(i64, Entry<FakeShard>) -> FakeShard { panic!("the shards of a core") };
    let error = Server::start(options(2, &dir), new_shards).unwrap_err();
    assert_eq!(
        error.to_string(),
        "oxia-core-0 panicked: the shards of a core"
    );
}

/// The start fails once the process may open no more files: compio doesn't
/// start on the control thread. It runs in a process of its own, whose limit
/// of files it lowers.
#[test]
fn test_server_start_fails_when_compio_fails() {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let dir = DataDir::new("compio");
        let _files = exhaust_files();
        let error = Server::start(options(1, &dir), |_: &Runtime| serving(drop_call)).unwrap_err();
        let failed = io::Error::from(Errno::MFILE);
        let expected = format!("failed to start compio on oxia-control: {failed}");
        assert_eq!(error.to_string(), expected);
        return;
    }
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::test_server_start_fails_when_compio_fails");
    let output = output(
        Command::new(std::env::current_exe().unwrap())
            .args([name.as_str(), "--exact"])
            .env(CHILD, "1"),
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
}

const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
const HANDSHAKE: &str = "/replication.OxiaCoordination/Handshake";
const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
const WRITE_STREAM: &str = "/io.oxia.proto.v1.OxiaClient/WriteStream";
const PUSH_SHARD_ASSIGNMENTS: &str = "/replication.OxiaCoordination/PushShardAssignments";
const WATCH: &str = "/grpc.health.v1.Health/Watch";
const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";
const WRITE: &str = "/io.oxia.proto.v1.OxiaClient/Write";
const CREATE_SESSION: &str = "/io.oxia.proto.v1.OxiaClient/CreateSession";
const GET_SHARD_ASSIGNMENTS: &str = "/io.oxia.proto.v1.OxiaClient/GetShardAssignments";
const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";
const FREEZE_SHARD: &str = "/replication.OxiaCoordination/FreezeShard";
const REMOVE_OBSERVER: &str = "/replication.OxiaCoordination/RemoveObserver";

/// The features that the terms of a split pin, and that its servers support.
const SPLIT_FEATURES: [Feature; 2] = [
    Feature::FEATURE_DB_CHECKSUM,
    Feature::FEATURE_SPLIT_DEFERRED_FILTER,
];
const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";

/// The id of the instance that the tests bind the servers to, as a call of the
/// cluster carries it.
const INSTANCE: [(&str, &str); 1] = [("instance-id", "cluster-a")];

/// The options of a server of `cores` on ports that the system picks, with its
/// database in `dir`, and its WAL in a directory of it.
fn options(cores: usize, dir: &DataDir) -> Options {
    let mut options = Options::default();
    options.server.cores = cores;
    options.server.public.bind_address = "127.0.0.1:0".to_owned();
    options.server.internal.bind_address = "127.0.0.1:0".to_owned();
    options.storage.database.dir.clone_from(&dir.0);
    options.storage.wal.dir = dir.0.join("wal");
    options.observability.metric.bind_address = "127.0.0.1:0".to_owned();
    options
}

/// What makes shards that hold each call that they get, and tell `held` of
/// it. Their close waits at `barrier` twice, for the test to see it and then
/// to let it go on, and ends the calls that they hold.
fn holding_calls(
    held: UnboundedSender<i64>,
    barrier: Arc<Barrier>,
) -> impl Fn(i64, Entry<FakeShard>) -> FakeShard + Clone + 'static {
    let calls = Rc::new(RefCell::new(Vec::<ShardEnd>::new()));
    let hold = Rc::clone(&calls);
    let serve = move |shard: Rc<FakeShard>, end| {
        hold.borrow_mut().push(end);
        held.send(shard.id).unwrap();
    };
    serving_and_closing(serve, move |_| {
        let (calls, barrier) = (Rc::clone(&calls), Arc::clone(&barrier));
        Box::pin(async move {
            barrier.wait().await;
            barrier.wait().await;
            for end in calls.take() {
                end.close(closed_calls());
            }
        })
    })
}

/// What makes shards that keep each call that they get past their close, and
/// tell `held` of it: the call ends once `release` has a permit for it.
fn keeping_calls(
    held: UnboundedSender<()>,
    release: Arc<Semaphore>,
) -> impl Fn(i64, Entry<FakeShard>) -> FakeShard + Clone + 'static {
    let runtime = Runtime::compio();
    serving(move |_, end| {
        let release = Arc::clone(&release);
        let ended = async move {
            release.acquire().await.unwrap().forget();
            end.close(closed_calls());
        };
        runtime.spawn(ended).detach();
        held.send(()).unwrap();
    })
}

/// Tells its receiver once dropped.
struct Dropped(UnboundedSender<()>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.send(()).unwrap();
    }
}

/// The status that the shards of [`holding_calls`] and [`keeping_calls`] end
/// their calls with.
fn closed_calls() -> Status {
    Status::new(Code::Unavailable, "the shard closed")
}

/// Writes the shard 0 of the default namespace of the server in `dir`, before
/// it starts: its log holds the writes of `entries`, of term 1, and its
/// database applied those up to `applied`, as a trimming of the log leaves
/// them. Each write puts `key-<offset>`. The server is bound to [`INSTANCE`].
fn seed_shard(dir: &DataDir, entries: RangeInclusive<i64>, applied: i64) {
    Runtime::block_on_compio(|runtime| async move {
        let mut manifest = Manifest::open(FileFs, &dir.0).await.unwrap();
        manifest.set_instance_id("cluster-a").await.unwrap();
        let (db, wal) = open_shard(&runtime, dir, Encoder::Hierarchical).await;
        let mut previous_crc = Some(1);
        for offset in 0..=entries.end().max(&applied).to_owned() {
            let entry = write_entry(offset, puts(vec![put(format!("key-{offset}"), "value")]));
            if entries.contains(&offset) {
                previous_crc = Some(wal.append_async(&entry, previous_crc).await.unwrap());
            }
            if offset <= applied {
                let bytes = entry.encode_to_vec();
                let view = LogEntryView::decode_view(&bytes).unwrap();
                apply_log_entry(&db, &view, &mut NoOpCallback, &mut WriteResponse::default())
                    .await
                    .unwrap();
            }
        }
        wal.sync().await.unwrap();
        wal.close().await.unwrap();
        db.close().await.unwrap();
    })
    .unwrap();
}

/// Opens the database and the log of the shard 0 of the default namespace of
/// the server in `dir`, as the server does.
async fn open_shard(
    runtime: &Runtime,
    dir: &DataDir,
    encoder: Encoder,
) -> (Db<FileFs>, Rc<Wal<FileFs>>) {
    let kv_factory = kvstore::Factory::new(
        StoreEnv::new(FileFs, runtime.clone()),
        kvstore::FactoryOptions {
            data_dir: dir.0.clone(),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        },
    );
    let db = Db::open(&kv_factory, DEFAULT_NAMESPACE, 0, Some(encoder))
        .await
        .unwrap();
    let wal_factory = wal::Factory::new(
        FileFs,
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: dir.0.join("wal"),
            ..wal::FactoryOptions::default()
        },
    );
    let wal = wal_factory
        .new_wal(DEFAULT_NAMESPACE, 0, NoTrimming)
        .await
        .unwrap();
    (db, wal)
}

/// The commit offset of a log that the test writes, which nothing trims.
struct NoTrimming;

impl CommitOffsetProvider for NoTrimming {
    fn commit_offset(&self) -> i64 {
        INVALID_OFFSET
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }
}

/// Binds the server of `dir` to the instance of [`INSTANCE`], before it
/// starts, without any shard.
fn bind_instance(dir: &DataDir) {
    Runtime::block_on_compio(|_| async {
        let mut manifest = Manifest::open(FileFs, &dir.0).await.unwrap();
        manifest.set_instance_id("cluster-a").await.unwrap();
    })
    .unwrap();
}

/// The `NewTerm` of `shard` of the default namespace for `term`, which pins
/// [`SPLIT_FEATURES`] and the notifications, as the coordinator's split does.
fn split_term(shard: i64, term: i64) -> NewTermRequest {
    NewTermRequest {
        namespace: DEFAULT_NAMESPACE.into(),
        shard,
        term,
        options: NewTermOptions {
            enable_notifications: true,
            features: SPLIT_FEATURES.map(Into::into).to_vec(),
            ..NewTermOptions::default()
        }
        .into(),
        ..NewTermRequest::default()
    }
}

fn hash_range(min: u32, max: u32) -> Int32HashRange {
    Int32HashRange {
        min_hash_inclusive: min,
        max_hash_inclusive: max,
        ..Int32HashRange::default()
    }
}

/// The `NewTerm` of the shard 0 of the default namespace for `term`.
fn new_term_request(term: i64) -> NewTermRequest {
    NewTermRequest {
        namespace: DEFAULT_NAMESPACE.into(),
        shard: 0,
        term,
        ..NewTermRequest::default()
    }
}

/// Calls `path` of the coordination service through `client` with `request`,
/// as the coordinator of [`INSTANCE`], and returns its answer, which must be
/// `Ok`.
async fn coordinate<Res: Message + Default>(
    client: &SendRequest<Bytes>,
    path: &str,
    request: &impl Message,
) -> Res {
    let (call, _send) = start(client, path, &INSTANCE, &[&request.encode_to_vec()]).await;
    let (messages, (code, message, _)) = answer(call).await;
    assert_eq!(code, "0", "{path}: {message}");
    Res::decode_from_slice(&messages[0]).unwrap()
}
/// The request of `NewTerm` for `shard`.
fn new_term(shard: u8) -> [u8; 2] {
    [0x10, shard]
}

/// The message of the health service that says `status`.
fn health(status: ServingStatus) -> Bytes {
    let response = HealthCheckResponse {
        status: status.into(),
        ..Default::default()
    };
    Bytes::from(response.encode_to_vec())
}

/// Binds the server of `client` to the instance of [`INSTANCE`].
async fn bind(client: &SendRequest<Bytes>) {
    let (call, _send) = start(client, HANDSHAKE, &[], &[b"\x0a\x09cluster-a"]).await;
    let (_, (code, ..)) = answer(call).await;
    assert_eq!(code, "0");
}

/// A client of h2's, on the runtime of compio's of the test, to `port` of
/// 127.0.0.1.
async fn connect(runtime: &Runtime, port: u16) -> SendRequest<Bytes> {
    let stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .await
        .unwrap();
    let io = TcpIo(Box::pin(AsyncStream::new(stream)));
    let (client, connection) = h2::client::handshake(io).await.unwrap();
    runtime
        .spawn(async move {
            let _ = connection.await;
        })
        .detach();
    client
}

/// The messages of a call, as they come.
struct Messages {
    body: RecvStream,
    deframer: MessageDeframer,
}

impl Messages {
    /// The messages of the answer to `call`.
    async fn of(call: ResponseFuture) -> Self {
        Messages {
            body: call.await.unwrap().into_body(),
            deframer: MessageDeframer::new(usize::MAX),
        }
    }

    /// The next message, or None once the call has no more.
    async fn next(&mut self) -> Option<Bytes> {
        loop {
            if let Some(message) = self.deframer.take_message().unwrap() {
                return Some(message);
            }
            let data = self.body.data().await?.unwrap();
            let flow_control = self.body.flow_control();
            flow_control.release_capacity(data.len()).unwrap();
            self.deframer.push(data);
        }
    }

    /// The code of the status that the call ends with, after its messages.
    async fn end(mut self) -> String {
        let trailers = self.body.trailers().await.unwrap().unwrap();
        let code = trailers.get("grpc-status").unwrap();
        code.to_str().unwrap().to_owned()
    }
}

/// A TCP connection with tokio's traits of IO, which h2 takes, as the
/// transport has it.
struct TcpIo(Pin<Box<AsyncStream<TcpStream>>>);

impl AsyncRead for TcpIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let stream = &mut self.0;
        let available = ready!(stream.as_mut().poll_fill_buf(cx))?;
        let len = available.len().min(buf.remaining());
        buf.put_slice(&available[..len]);
        stream.as_mut().consume(len);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for TcpIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        futures_io::AsyncWrite::poll_write(self.0.as_mut(), cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures_io::AsyncWrite::poll_flush(self.0.as_mut(), cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures_io::AsyncWrite::poll_close(self.0.as_mut(), cx)
    }
}

/// The response to a GET of `/metrics` on `port` of 127.0.0.1.
fn get_metrics(port: u16) -> String {
    let mut stream = std::net::TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap();
    let request = "GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    std::io::Write::write_all(&mut stream, request.as_bytes()).unwrap();
    let mut response = String::new();
    std::io::Read::read_to_string(&mut stream, &mut response).unwrap();
    response
}

/// Held by each test that binds ports, while it runs, as Go runs the tests of
/// a package one at a time: a port that a test frees stays free until it
/// binds it again.
fn ports() -> MutexGuard<'static, ()> {
    static PORTS: Mutex<()> = Mutex::new(());
    PORTS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A directory of a test, which it doesn't have yet, and which goes once
/// dropped.
struct DataDir(PathBuf, Option<OnDisk>);

impl DataDir {
    fn new(name: &str) -> Self {
        let mut dir = Self::for_child(name);
        dir.1 = Some(OnDisk::new());
        dir
    }

    /// One for a process of the test, which has no store on disk in this one.
    fn for_child(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("oxia-server-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        DataDir(dir, None)
    }
}

impl Drop for DataDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Lowers the limit of files of the process, and opens files until it may
/// open no more.
fn exhaust_files() -> Vec<File> {
    let limit = getrlimit(Resource::Nofile);
    let lowered = Rlimit {
        current: Some(64),
        maximum: limit.maximum,
    };
    setrlimit(Resource::Nofile, lowered).unwrap();
    let mut files = Vec::new();
    loop {
        match File::open(Path::new("/dev/null")) {
            Ok(file) => files.push(file),
            Err(error) => {
                assert_eq!(error.raw_os_error(), Some(Errno::MFILE.raw_os_error()));
                return files;
            }
        }
    }
}

/// The value of the series of the metric `name` in `text`, as the endpoint
/// of the metrics gives it, whose labels have each of `labels`, written
/// `key="value"`.
fn value(text: &str, name: &str, labels: &[&str]) -> Option<f64> {
    text.lines().find_map(|line| {
        let series = line.strip_prefix(name)?;
        if !series.starts_with(['{', ' ']) {
            return None;
        }
        let (series, value) = series.rsplit_once(' ')?;
        let matches = labels.iter().all(|label| series.contains(label));
        matches.then(|| value.parse().unwrap())
    })
}

fn host_options(cores: usize) -> Options {
    let mut options = Options::default();
    options.server.cores = cores;
    options.server.public.bind_address = "127.0.0.1:0".to_owned();
    options.server.internal.bind_address = "127.0.0.1:0".to_owned();
    options.storage.database.dir = PathBuf::from("/data/db");
    options.storage.wal.dir = PathBuf::from("/data/wal");
    options.feature_flags.authority_validation = Some(false);
    options
}

#[derive(Default)]
struct Network {
    ports: RefCell<HashMap<String, Vec<Incoming>>>,
    next_port: Cell<u16>,
    dials: RefCell<Vec<String>>,
    disks: RefCell<Vec<SimFs>>,
}

impl Network {
    fn bind(&self, bind_address: &str, count: NonZeroUsize) -> Vec<MemoryListener> {
        let host = bind_address.rsplit_once(':').unwrap().0;
        self.next_port.set(self.next_port.get() + 1);
        let address: SocketAddr = format!("{host}:{}", 6000 + self.next_port.get())
            .parse()
            .unwrap();
        let (senders, listeners) = (0..count.get())
            .map(|_| {
                let (sender, connections) = unbounded_channel();
                let listener = MemoryListener {
                    address,
                    connections: RefCell::new(connections),
                };
                (sender, listener)
            })
            .unzip();
        self.ports.borrow_mut().insert(address.to_string(), senders);
        listeners
    }

    async fn client(&self, runtime: &Runtime, port: u16) -> SendRequest<Bytes> {
        let io = self.dial(&format!("127.0.0.1:{port}"), None).await.unwrap();
        let (client, connection) = h2::client::handshake(io).await.unwrap();
        runtime
            .spawn(async move {
                let _ = connection.await;
            })
            .detach();
        client
    }
}

impl Dialer for Network {
    fn dial(&self, address: &str, _: Option<ClientTlsConfig>) -> Dialed {
        self.dials.borrow_mut().push(address.to_owned());
        let (client, server) = tokio::io::duplex(1 << 16);
        let peer = SocketAddr::from((Ipv4Addr::LOCALHOST, 50000));
        let ports = self.ports.borrow();
        let sent = ports
            .get(address)
            .map(|cores| cores[0].send((server, peer)));
        Box::pin(async move {
            match sent {
                Some(Ok(())) => Ok(Box::new(client) as Box<dyn Io>),
                _ => Err(Status::new(Code::Unavailable, "connection refused")),
            }
        })
    }
}

type Incoming = UnboundedSender<(DuplexStream, SocketAddr)>;

struct MemoryListener {
    address: SocketAddr,
    connections: RefCell<UnboundedReceiver<(DuplexStream, SocketAddr)>>,
}

impl Listener for MemoryListener {
    type Stream = DuplexStream;

    fn local_addr(&self) -> SocketAddr {
        self.address
    }

    async fn accept(&self) -> io::Result<(DuplexStream, SocketAddr)> {
        let next = poll_fn(|cx| self.connections.borrow_mut().poll_recv(cx)).await;
        next.ok_or_else(|| io::Error::other("unbound"))
    }

    async fn close(self) {}
}

struct TestHost {
    network: Rc<Network>,
    node: Node,
    cores: Option<Node>,
    control: Cell<bool>,
    fs: SimFs,
}

impl TestHost {
    fn new(network: &Rc<Network>, node: Node) -> TestHost {
        let fs = SimFs::new();
        network.disks.borrow_mut().push(fs.clone());
        TestHost {
            network: Rc::clone(network),
            node,
            cores: None,
            control: Cell::new(false),
            fs,
        }
    }

    fn manifest_written(network: &Network) -> bool {
        let disks = network.disks.borrow();
        let manifest = Path::new("/data/db").join("MANIFEST");
        disks.iter().all(|fs| fs.durable(&manifest).is_some())
    }
}

impl Host for TestHost {
    type Fs = SimFs;
    type Listener = MemoryListener;

    fn fs(&self) -> SimFs {
        self.fs.clone()
    }

    fn dialer(&self) -> Rc<dyn Dialer> {
        Rc::clone(&self.network) as Rc<dyn Dialer>
    }

    fn bind(
        &self,
        name: &str,
        bind_address: &str,
        count: NonZeroUsize,
    ) -> Result<Vec<MemoryListener>, grpc_server::StartError> {
        if bind_address.starts_with("refused") {
            return Err(grpc_server::StartError {
                name: name.to_owned(),
                bind_address: bind_address.to_owned(),
                source: io::Error::from(io::ErrorKind::AddrInUse),
            });
        }
        Ok(self.network.bind(bind_address, count))
    }

    fn runtime(&self) -> Runtime {
        match &self.cores {
            Some(cores) if self.control.replace(true) => cores.runtime(),
            _ => self.node.runtime(),
        }
    }
}
