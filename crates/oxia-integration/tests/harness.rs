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

//! The tests of the harness itself (docs/rust/5-testing.md §5): what the
//! simulated build of the crates gives the scenarios, through their public
//! API.

#![cfg(compio_sim)]

use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, HeaderValue};
use oxia_error::{Code, Status};
use oxia_rpc::client_pool::ClientPool;
use oxia_rpc::connection::Connection;
use oxia_rpc::grpc_server::{Call, GrpcServer, Service};
use oxia_rpc::sim_faults::{GrpcFaults, MethodClass, NO_FAULTS};
use oxia_rt::{Instant, Runtime};

/// In a simulation, an instant of std is the instant of the run that it is,
/// by its distance from now, before now or after.
#[test]
fn test_instant_from_std_in_a_simulation_counts_from_its_start() {
    oxia_integration::test(|runtime| async move {
        runtime.sleep(Duration::from_secs(10)).await;
        let now = std::time::Instant::now();
        let past = Instant::from_std(now - Duration::from_secs(3));
        assert_eq!(runtime.now() - past, Duration::from_secs(3));
        let ahead = Instant::from_std(now + Duration::from_secs(2));
        assert_eq!(ahead - runtime.now(), Duration::from_secs(2));
    });
}

/// Outside a simulation, the runtime of a simulated build reads the clocks of
/// the system.
#[test]
fn test_runtime_outside_a_simulation_reads_the_system_clocks() {
    let runtime = Runtime::compio();
    let before = Instant::from_std(std::time::Instant::now());
    assert!(runtime.now() >= before);
    assert!(runtime.system_time() > std::time::UNIX_EPOCH);
}

#[test]
fn test_method_class_of_the_methods_of_oxia() {
    let cases = [
        (
            "/io.oxia.proto.v1.OxiaClient/Write",
            Some(MethodClass::Write),
        ),
        (
            "/io.oxia.proto.v1.OxiaClient/WriteStream",
            Some(MethodClass::Write),
        ),
        ("/io.oxia.proto.v1.OxiaClient/Read", Some(MethodClass::Read)),
        ("/io.oxia.proto.v1.OxiaClient/List", Some(MethodClass::Read)),
        (
            "/io.oxia.proto.v1.OxiaClient/RangeScan",
            Some(MethodClass::Read),
        ),
        (
            "/io.oxia.proto.v1.OxiaClient/GetSequenceUpdates",
            Some(MethodClass::Read),
        ),
        (
            "/io.oxia.proto.v1.OxiaClient/CreateSession",
            Some(MethodClass::Session),
        ),
        (
            "/io.oxia.proto.v1.OxiaClient/KeepAlive",
            Some(MethodClass::Session),
        ),
        (
            "/io.oxia.proto.v1.OxiaClient/CloseSession",
            Some(MethodClass::Session),
        ),
        (
            "/io.oxia.proto.v1.OxiaClient/GetNotifications",
            Some(MethodClass::Notify),
        ),
        (
            "/io.oxia.proto.v1.OxiaClient/GetShardAssignments",
            Some(MethodClass::Coordinator),
        ),
        (
            "/replication.OxiaLogReplication/Replicate",
            Some(MethodClass::Replication),
        ),
        (
            "/replication.OxiaLogReplication/SendSnapshot",
            Some(MethodClass::Replication),
        ),
        (
            "/replication.OxiaCoordination/NewTerm",
            Some(MethodClass::Coordinator),
        ),
        ("/io.oxia.proto.v1.OxiaClient/Unknown", None),
        ("/grpc.health.v1.Health/Check", None),
        ("/io.oxia.proto.v1.OxiaAdmin/ListNamespaces", None),
        ("no-slash", None),
        ("/no-method", None),
    ];
    for (path, class) in cases {
        assert_eq!(MethodClass::of(path), class, "{path}");
    }
}

#[test]
fn test_grpc_faults_default_and_none() {
    let faults = GrpcFaults::default();
    for class in MethodClass::ALL {
        let expected = if class == MethodClass::Coordinator {
            20
        } else {
            10
        };
        assert_eq!(faults.rate(class), expected, "{class:?}");
    }
    assert_eq!(faults.delay_max(), Duration::from_millis(200));
    assert!(!faults.is_none());
    assert!(GrpcFaults::none().is_none());
    assert_eq!(GrpcFaults::none().delay_max(), Duration::ZERO);
}

#[test]
fn test_grpc_faults_with_rate_caps_at_a_thousand() {
    let faults = GrpcFaults::none().with_rate(MethodClass::Read, 5000);
    assert_eq!(faults.rate(MethodClass::Read), 1000);
    assert_eq!(faults.rate(MethodClass::Write), 0);
    assert!(!faults.is_none());
}

#[test]
fn test_grpc_faults_leave_a_simulation_without_them_alone() {
    with_echo(|_, connection| async move {
        for _ in 0..20 {
            assert_eq!(write(&connection, HeaderMap::new()).await.unwrap(), "put");
        }
        compio_sim::buggify::force_value(GrpcFaults::SWITCH, GrpcFaults::none());
        assert_eq!(write(&connection, HeaderMap::new()).await.unwrap(), "put");
    });
}

#[test]
fn test_grpc_faults_abort_every_call_at_a_rate_of_a_thousand() {
    with_echo(|_, connection| async move {
        let faults = GrpcFaults::none().with_rate(MethodClass::Write, 1000);
        compio_sim::buggify::force_value(GrpcFaults::SWITCH, faults);
        for _ in 0..20 {
            let status = write(&connection, HeaderMap::new()).await.unwrap_err();
            assert!(is_abort(&status), "{status}");
        }
        // The calls of a test's checks, and the other classes, get none
        let mut exempt = HeaderMap::new();
        exempt.insert(NO_FAULTS, HeaderValue::from_static("1"));
        assert_eq!(write(&connection, exempt).await.unwrap(), "put");
        let read = "/io.oxia.proto.v1.OxiaClient/Read";
        let echoed = connection.invoke(read, Bytes::new(), HeaderMap::new(), None);
        assert_eq!(echoed.await.unwrap(), "");
    });
}

/// Every kind of fault, at a rate of a half: the calls that end, by the fault
/// they got.
#[test]
fn test_grpc_faults_inject_each_kind_of_fault() {
    with_echo(|runtime, connection| async move {
        let faults = GrpcFaults::none()
            .with_rate(MethodClass::Write, 500)
            .with_delay_max(Duration::from_millis(50));
        compio_sim::buggify::force_value(GrpcFaults::SWITCH, faults);
        let mut outcomes = BTreeMap::<String, u32>::new();
        let started = runtime.now();
        for _ in 0..120 {
            let outcome = match write(&connection, HeaderMap::new()).await {
                Ok(_) => "answered".to_owned(),
                Err(status) if status.message().starts_with("injected fault: ") => {
                    status.message().to_owned()
                }
                Err(status) => {
                    assert!(is_abort(&status), "{status}");
                    "aborted".to_owned()
                }
            };
            *outcomes.entry(outcome).or_default() += 1;
        }
        let kinds: Vec<_> = outcomes.keys().map(String::as_str).collect();
        assert_eq!(
            kinds,
            [
                "aborted",
                "answered",
                "injected fault: the call stalled",
                "injected fault: the response was lost",
                "injected fault: the stream was reset",
            ],
            "{outcomes:?}"
        );
        // The delays, and the stalls of a minute each
        assert!(runtime.now() - started > Duration::from_secs(60));
    });
}

/// A write of the clients, which [`Echo`] answers.
const WRITE: &str = "/io.oxia.proto.v1.OxiaClient/Write";

/// The codes that the gRPC faults abort a call with before it opens, as a
/// channel or a proxy fails one.
const ABORT_CODES: [Code; 5] = [
    Code::Unavailable,
    Code::DeadlineExceeded,
    Code::Internal,
    Code::Canceled,
    Code::ResourceExhausted,
];

/// Answers each call with its request, whatever its method.
struct Echo;

impl Service for Echo {
    async fn call(&self, mut call: Call) -> Status {
        let echoed = match call.requests.single().await {
            Ok(message) => call.responses.send(message).await,
            Err(status) => Err(status),
        };
        echoed.err().unwrap_or_else(|| Status::new(Code::Ok, ""))
    }
}

/// Runs `test` on compio-sim with a server of [`Echo`] and a connection to it.
fn with_echo<F, Fut>(test: F)
where
    F: Fn(Runtime, Rc<Connection>) -> Fut + Sync,
    Fut: Future<Output = ()>,
{
    oxia_integration::test(|runtime| async {
        let server = GrpcServer::start(&runtime, "test", "127.0.0.1:0", Rc::new(Echo), None, None);
        let server = server.await.expect("the server starts");
        let target = format!("127.0.0.1:{}", server.port());
        let connection = ClientPool::new(&runtime, None, None)
            .replication_rpc(&target)
            .expect("a target of host:port");
        test(runtime, connection).await;
        server.close().await;
    });
}

async fn write(connection: &Connection, metadata: HeaderMap) -> Result<Bytes, Status> {
    let request = Bytes::from_static(b"put");
    connection.invoke(WRITE, request, metadata, None).await
}

/// Whether `status` is that of a call aborted before it opened.
fn is_abort(status: &Status) -> bool {
    ABORT_CODES.contains(&status.code())
}
