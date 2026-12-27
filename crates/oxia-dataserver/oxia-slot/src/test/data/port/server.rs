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

//! The gRPC server of a port, on a slot of its own, with a service of the test.

use std::net::Ipv4Addr;
use std::process::Command;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use grpc_compio::server::{Call, Listener, Service, SlotContext, Slots, SlotsHandle};
use grpc_compio::service::CallType;
use grpc_compio::{Code, Status};
use http::{HeaderMap, HeaderValue};
use oxia_async::CancellationToken;
use oxia_logging::configure_logger;
use oxia_metrics::gather;
use oxia_proto::services::find_call_type;
use oxia_rpc::client::{Client, build_endpoint};
use oxia_rpc::grpc::MAX_GRPC_FRAME_SIZE;
use oxia_tls::tests::TempDir;
use oxia_tls::{ClientTlsConfig, TlsOptions};
use socket2::{Domain, Socket, Type};
use tracing::{Level, Span};

use super::*;

const ECHO: &str = "/io.oxia.proto.v1.OxiaClient/KeepAlive";

/// A message longer than the windows of HTTP/2, and than the 4 MiB that gRPC
/// takes by default.
#[compio::test]
async fn test_grpc_server_takes_large_messages() {
    let server = TestServer::start(TlsOptions::default(), Echo).await;
    let message: Bytes = (0..6 << 20).map(|i: u32| i as u8).collect();
    let client = server.client(None);
    let answered = client.invoke(ECHO, message.clone(), HeaderMap::new(), None);
    assert_eq!(answered.await.unwrap(), message);
    server.close().await;
}

/// A header longer than the 16 KiB that grpc-compio takes by default.
#[compio::test]
async fn test_grpc_server_takes_long_headers() {
    let server = TestServer::start(TlsOptions::default(), Echo).await;
    let token = HeaderValue::try_from("a".repeat(64 << 10)).unwrap();
    let headers = HeaderMap::from_iter([(http::header::AUTHORIZATION, token)]);
    let client = server.client(None);
    let answered = client.invoke(ECHO, Bytes::from("a"), headers, None);
    assert_eq!(answered.await.unwrap(), "a");
    server.close().await;
}

#[compio::test]
async fn test_grpc_server_serves_calls_over_tls() {
    let files = TempDir::new("grpc-server");
    let server = TestServer::start(files.key_pair("localhost"), Echo).await;
    let options = TlsOptions {
        enabled: Some(true),
        insecure_skip_verify: true,
        ..TlsOptions::default()
    };
    let client = server.client(options.try_into_client_tls_conf().unwrap());
    let answered = client.invoke(ECHO, Bytes::from("a"), HeaderMap::new(), None);
    assert_eq!(answered.await.unwrap(), "a");
    server.close().await;
}

/// With the logger of the servers, a call has a span at debug and none at
/// info, their usual level: the logger leaves it out by the module of
/// grpc-compio that opens it, which another release may rename. The logger is that of the process.
#[compio::test]
async fn test_grpc_server_opens_no_span_per_call_at_info() {
    if run_alone("test_grpc_server_opens_no_span_per_call_at_info") {
        return;
    }
    let spans = Spans::default();
    let server = TestServer::start(TlsOptions::default(), spans.clone()).await;
    let client = server.client(None);
    for level in [Level::DEBUG, Level::INFO] {
        configure_logger(level, false);
        let answered = client.invoke(ECHO, Bytes::new(), HeaderMap::new(), None);
        answered.await.unwrap();
    }
    assert_eq!(*spans.0.lock().unwrap(), [true, false]);
    server.close().await;
}

/// Both sides count the calls of Oxia's methods, under Go's names. The metrics are those of the
/// process.
#[compio::test]
async fn test_grpc_server_counts_the_calls() {
    if run_alone("test_grpc_server_counts_the_calls") {
        return;
    }
    const CLIENT: &str = "/io.oxia.proto.v1.OxiaClient";
    let server = TestServer::start(TlsOptions::default(), Echo).await;
    let client = server.client(None);
    // The last is none of Oxia's
    for (path, messages, code) in [
        (format!("{CLIENT}/CloseSession"), 1, Code::Ok),
        (format!("{CLIENT}/RangeScan"), 1, Code::Ok),
        (format!("{CLIENT}/WriteStream"), 2, Code::Ok),
        (format!("{CLIENT}/Write"), 1, Code::InvalidArgument),
        ("/test/Other".to_owned(), 1, Code::Ok),
    ] {
        let stream = client.open(&path, HeaderMap::new(), None).await.unwrap();
        for _ in 0..messages {
            stream.send_message(Bytes::from("a")).await.unwrap();
        }
        stream.close_send();
        let ended = loop {
            match stream.message().await {
                Ok(Some(_)) => {}
                Ok(None) => break Code::Ok,
                Err(status) => break status.code(),
            }
        };
        assert_eq!(ended, code, "{path}");
    }

    let replicate = "/replication.OxiaLogReplication/Replicate";
    let stream = client.open(replicate, HeaderMap::new(), None).await;
    let stream = stream.unwrap();
    stream.send_message(Bytes::from("a")).await.unwrap();
    stream.message().await.unwrap().unwrap();
    drop(stream);
    while count("server_handled", "Replicate", "bidi_stream", "Canceled") == 0 {
        oxia_rt::sleep(Duration::from_millis(1)).await;
    }
    server.close().await;
    // The client doesn't count the end of a call that it drops
    for (method, call_type, code, [requests, responses], client_handled) in [
        ("CloseSession", "unary", "OK", [1, 1], 1),
        ("RangeScan", "server_stream", "OK", [1, 3], 1),
        ("WriteStream", "bidi_stream", "OK", [2, 2], 1),
        ("Write", "unary", "InvalidArgument", [1, 0], 1),
        ("Replicate", "bidi_stream", "Canceled", [1, 1], 0),
    ] {
        for (counter, code, expected) in [
            ("server_started", "", 1),
            ("server_msg_received", "", requests),
            ("server_msg_sent", "", responses),
            ("server_handled", code, 1),
            ("client_started", "", 1),
            ("client_msg_sent", "", requests),
            ("client_msg_received", "", responses),
            ("client_handled", code, client_handled),
        ] {
            let counted = count(counter, method, call_type, code);
            assert_eq!(counted, expected, "{method} {counter}");
        }
    }
    assert!(!gather().contains("grpc_method=\"Other\""));
}

/// The value of a counter of the calls to `method`, 0 without one.
fn count(counter: &str, method: &str, call_type: &str, code: &str) -> u64 {
    let name = format!("grpc_{counter}_total{{");
    let method = format!("grpc_method=\"{method}\"");
    let call_type = format!("grpc_type=\"{call_type}\"");
    let code = match code {
        "" => String::new(),
        code => format!("grpc_code=\"{code}\""),
    };
    let text = gather();
    let line = text.lines().find(|line| {
        line.starts_with(&name)
            && [&method, &call_type, &code]
                .iter()
                .all(|label| line.contains(*label))
    });
    line.map_or(0, |line| line.rsplit_once(' ').unwrap().1.parse().unwrap())
}

/// Answers each message of a call with itself, three times for `RangeScan`,
/// and refuses those of `Write`.
#[derive(Clone)]
struct Echo;

impl Service for Echo {
    async fn call(&self, mut call: Call) -> Status {
        call.requests
            .set_max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
        let echoed = async {
            while let Some(message) = call.requests.message().await? {
                let answers = match call.path().rsplit('/').next() {
                    Some("Write") => return Err(Status::invalid_argument("refused")),
                    Some("RangeScan") => 3,
                    _ => 1,
                };
                for _ in 0..answers {
                    call.responses.send_message(message.clone()).await?;
                }
            }
            Ok(())
        };
        echoed.await.err().unwrap_or_else(|| Status::ok(""))
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        find_call_type(method)
    }
}

/// Answers a call with nothing, and notes whether it has a span.
#[derive(Clone, Default)]
struct Spans(Arc<Mutex<Vec<bool>>>);

impl Service for Spans {
    async fn call(&self, mut call: Call) -> Status {
        self.0.lock().unwrap().push(!Span::current().is_disabled());
        let answered = call.responses.send_message(Bytes::new()).await;
        answered.err().unwrap_or_else(|| Status::ok(""))
    }
}

/// What the slots count on of grpc-compio, whatever the settings: a server whose socket fails for good
/// says why, and its slot stops. Here the socket doesn't listen.
#[compio::test]
async fn test_a_server_fails_when_its_socket_fails() {
    let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    socket.bind(&address.into()).unwrap();
    let listener = Listener::from_std(socket.into()).unwrap();
    let mut server = Server::builder().listener(listener);
    assert!(server.fallback(Echo).serve().await.is_err());
}

/// Runs the test `test` of this file again, in a process of its own, and returns whether it did: false
/// in that process, which then runs the test.
fn run_alone(test: &str) -> bool {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return false;
    }
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::{test}");
    let mut child = Command::new(std::env::current_exe().unwrap());
    let output = child.args([name.as_str(), "--exact"]).env(CHILD, "1");
    let output = output.output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
    true
}

/// The server of a port of 127.0.0.1, which the system picks.
struct TestServer(SlotsHandle);

impl TestServer {
    /// A server with `tls` that has every call answered by `service`.
    async fn start(tls: TlsOptions, service: impl Service + Clone + Send + Sync) -> TestServer {
        let config = GrpcPortConfig {
            bind_address: "127.0.0.1:0".to_owned(),
            tls,
            ..GrpcPortConfig::default()
        };
        let server = GrpcServer::new("test", &config).await.unwrap();
        let slots = Slots::new("port", 1).add_server(move |_: SlotContext| {
            let (server, service) = (server.clone(), service.clone());
            async move {
                let tasks = Rc::new(Tasks::new(CancellationToken::new()));
                Ok::<_, BoxError>(server.build(&tasks).await?.fallback(service))
            }
        });
        let slots = slots.serve();
        slots.ready().await.unwrap();
        TestServer(slots)
    }

    fn client(&self, tls: Option<ClientTlsConfig>) -> Client {
        let address = self.0.local_addrs()[0].to_string();
        Client::new(build_endpoint(&address, tls).unwrap().connect_lazy())
    }

    /// Stops the server, once the calls left have ended.
    async fn close(self) {
        self.0.shutdown();
        self.0.await.unwrap();
    }
}
