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

//! The gRPC servers of the two ports, as the data slots start them, and what they count on of grpc-compio
//! and of the logger, on a bare server.

use std::io::{ErrorKind, Read, Write};
use std::net::{Ipv4Addr, TcpStream};
use std::sync::Mutex;

use bytes::Bytes;
use grpc_compio::server::{Call, Service, SlotHandle};
use grpc_compio::service::CallType;
use grpc_compio::{Code, Status};
use http::{HeaderMap, HeaderValue};
use oxia_auth::PROVIDER_OIDC;
use oxia_ds_config::Config;
use oxia_ds_shard::tests::TempDir;
use oxia_ds_shard::transport::ReplicationProviderFactory;
use oxia_logging::configure_logger;
use oxia_metrics::gather;
use oxia_proto::services::find_call_type;
use oxia_rpc::client::{Client, build_endpoint};
use oxia_tls::{ClientTlsConfig, TlsOptions};
use roble::FileFs;
use socket2::{Domain, Socket, Type};
use tracing::{Level, Span};

use self::Port::{Internal, Public};

use super::*;
use crate::CtlSlots;
use crate::tests::fixtures::{INSTANCE, Start, TestCtl, TestData, new_manifest, run_alone};

const ECHO: &str = "/io.oxia.proto.v1.OxiaClient/KeepAlive";
const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";

/// A call to each service of each port, with a message that has the shard 1.
const CALLS: [(Port, &str, &[u8]); 4] = [
    (Public, "/io.oxia.proto.v1.OxiaClient/Write", b"\x08\x01"),
    (
        Public,
        "/io.streamnative.oxia.proto.OxiaClient/Write",
        b"\x08\x01",
    ),
    (
        Internal,
        "/replication.OxiaCoordination/GetStatus",
        b"\x08\x01",
    ),
    (
        Internal,
        "/replication.OxiaLogReplication/Truncate",
        b"\x10\x01",
    ),
];

/// A wildcard binds IPv6 where it can take IPv4 too. Even where sockets start
/// IPv6-only, an IPv4 client must reach both ports.
#[compio::test]
async fn test_each_wildcard_port_accepts_ipv4() {
    let server = TestServer::start_on(GrpcPortConfig {
        bind_address: "0.0.0.0:0".to_owned(),
        ..GrpcPortConfig::default()
    })
    .await;
    let addresses: [SocketAddr; 2] = server.data.local_addrs().try_into().unwrap();
    let connected =
        addresses.map(|addr| TcpStream::connect((Ipv4Addr::LOCALHOST, addr.port())).map(drop));
    server.close().await;
    assert!(
        connected.iter().all(Result::is_ok),
        "{addresses:?}: {connected:?}"
    );
}

/// Each service of each port takes a message longer than the windows of HTTP/2, and than the 4 MiB that
/// gRPC takes by default: it answers as to a short one.
#[compio::test]
async fn test_each_port_takes_large_messages() {
    let server = TestServer::start(TlsOptions::default()).await;
    // A field 100 that no message has, of 6 MiB
    let large = [&b"\xa2\x06\x80\x80\x80\x03"[..], &vec![0; 6 << 20]].concat();
    for (port, path, message) in CALLS {
        let client = server.client(port, None);
        let answer = async |message| {
            let answered = client.invoke(path, message, of_instance(), None).await;
            // None of them has the shard, or a leader of it
            let refused = answered.unwrap_err();
            (refused.code(), refused.message().to_owned())
        };
        let short = answer(Bytes::from_static(message)).await;
        assert_ne!(short.0, Code::Internal, "{path}: {short:?}");
        let long = answer(Bytes::from([message, &large].concat())).await;
        assert_eq!(long, short, "{path}");
    }
    server.close().await;
}

/// Each port widens the windows of the streams for a client that fills them, as grpc-go does: what
/// comes between a ping and its answer is what the link takes. The window of the connection is wide from
/// the start, so that a call that waits doesn't hold back the others.
#[compio::test]
async fn test_each_port_widens_the_windows_of_a_fast_client() {
    let server = TestServer::start(TlsOptions::default()).await;
    for port in [Public, Internal] {
        let mut client = RawClient::connect(server.data.local_addrs()[port as usize]);
        let widened = client.next(RawClient::WINDOW_UPDATE);
        assert_eq!(widened, ((16_u32 << 20) - 65_535).to_be_bytes(), "{port:?}");
        client.send(RawClient::UNKNOWN, 0, &[0; 1024]);
        let ping = client.next(RawClient::PING);
        for _ in 0..4 {
            client.send(RawClient::UNKNOWN, 0, &[0; 16 << 10]);
        }
        client.send(RawClient::PING, RawClient::ACK, &ping);
        // The setting 4 alone: the window that a stream starts with
        let settings = client.next(RawClient::SETTINGS);
        let (id, window) = settings.split_at(2);
        assert_eq!(id, [0, 4], "{port:?}");
        let window = u32::from_be_bytes(window.try_into().unwrap());
        assert!(window > 2 * 65_535, "{port:?}: {window}");
    }
    server.close().await;
}

/// Each port refuses a call without a token, if it is told to check them.
#[compio::test]
async fn test_each_port_checks_the_tokens() {
    const KEY: &str = "-----BEGIN PUBLIC KEY-----
MCowBQYDK2VwAyEAGb9ECWmEzf6FQbrBZ9w7lshQhqowtrbLDFw4rXAxZuE=
-----END PUBLIC KEY-----
";
    let files = TempDir::new("token-key");
    std::fs::create_dir_all(&files.0).unwrap();
    let key_file = files.0.join("key.pem");
    std::fs::write(&key_file, KEY).unwrap();
    let issuer = serde_json::json!({"allowedAudiences": "oxia", "staticKeyFile": key_file});
    let auth = AuthOptions {
        provider: PROVIDER_OIDC.to_owned(),
        provider_params: serde_json::json!({"issuers": {"https://issuer": issuer}}).to_string(),
        ..AuthOptions::default()
    };
    let server = TestServer::start_with(TlsOptions::default(), auth).await;
    for port in [Public, Internal] {
        let client = server.client(port, None);
        let called = client.invoke(HEALTH_CHECK, Bytes::new(), of_instance(), None);
        let refused = called.await.unwrap_err();
        assert_eq!(refused.code(), Code::Unauthenticated, "{port:?}");
    }
    server.close().await;
}

/// A slot whose port can't check the tokens as it is told to doesn't start.
#[compio::test]
#[should_panic(expected = "not implemented: authentication provider")]
async fn test_ports_need_a_known_authentication_provider() {
    let auth = AuthOptions {
        provider: "unknown".to_owned(),
        ..AuthOptions::default()
    };
    TestServer::start_with(TlsOptions::default(), auth).await;
}

/// Each port keeps the connection of a client that cancels many calls before the server takes them up, as
/// when their deadlines pass together: the client's other calls go on.
#[compio::test]
async fn test_each_port_takes_any_number_of_cancelled_calls() {
    let server = TestServer::start(TlsOptions::default()).await;
    for (port, path, _) in [CALLS[0], CALLS[2]] {
        let address = server.data.local_addrs()[port as usize];
        assert_eq!(cancel_calls(address, path, 2_000), None, "{port:?}");
    }
    server.close().await;
}

/// Each port takes a header longer than the 16 KiB that grpc-compio takes by default.
#[compio::test]
async fn test_each_port_takes_long_headers() {
    let server = TestServer::start(TlsOptions::default()).await;
    let token = HeaderValue::try_from("a".repeat(64 << 10)).unwrap();
    for port in [Public, Internal] {
        let headers = HeaderMap::from_iter([(http::header::AUTHORIZATION, token.clone())]);
        let client = server.client(port, None);
        let checked = client.invoke(HEALTH_CHECK, Bytes::new(), headers, None);
        assert_eq!(checked.await.unwrap(), b"\x08\x01"[..], "{port:?}");
    }
    server.close().await;
}

/// Each port serves TLS, and nothing without it. How each checks the tokens is tested on a whole
/// server, in oxia-ds-server.
#[compio::test]
async fn test_each_port_serves_calls_over_tls() {
    let files = oxia_tls::tests::TempDir::new("grpc-server");
    let server = TestServer::start(files.key_pair("localhost")).await;
    let options = TlsOptions {
        enabled: Some(true),
        insecure_skip_verify: true,
        ..TlsOptions::default()
    };
    let tls = options.try_into_client_tls_conf().unwrap();
    for port in [Public, Internal] {
        let check = async |tls| {
            let client = server.client(port, tls);
            let checked = client.invoke(HEALTH_CHECK, Bytes::new(), HeaderMap::new(), None);
            checked.await
        };
        assert_eq!(
            check(tls.clone()).await.unwrap(),
            b"\x08\x01"[..],
            "{port:?}"
        );
        let refused = check(None).await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable, "{port:?}");
    }
    server.close().await;
}

/// Each port keeps a client whose TLS handshake is slow, for longer than the 10 s that grpc-compio gives
/// it by default.
#[compio::test]
async fn test_each_port_waits_for_a_slow_tls_handshake() {
    let files = oxia_tls::tests::TempDir::new("slow-handshake");
    let server = TestServer::start(files.key_pair("localhost")).await;
    let clients = [Public, Internal].map(|port| {
        let address = server.data.local_addrs()[port as usize];
        let mut client = TcpStream::connect(address).unwrap();
        client.write_all(b"\x16\x03\x01").unwrap();
        client.set_nonblocking(true).unwrap();
        (port, client)
    });
    oxia_rt::sleep(Duration::from_secs(11)).await;
    for (port, mut client) in clients {
        let read = client.read(&mut [0]).map_err(|error| error.kind());
        assert_eq!(read, Err(ErrorKind::WouldBlock), "{port:?}");
    }
    server.close().await;
}

/// Each port counts the calls that it serves itself, once. The metrics are those of the process.
#[compio::test]
async fn test_each_port_counts_its_calls() {
    if run_alone(module_path!(), "test_each_port_counts_its_calls") {
        return;
    }
    let server = TestServer::start(TlsOptions::default()).await;
    for (port, path, message) in [CALLS[0], CALLS[2]] {
        let client = server.client(port, None);
        let message = Bytes::from_static(message);
        let answered = client.invoke(path, message, of_instance(), None).await;
        answered.unwrap_err();
        let method = path.rsplit('/').next().unwrap();
        assert_eq!(count("server_started", method, "unary", ""), 1, "{path}");
    }
    server.close().await;
}

/// With the logger of the servers, a call has a span at debug and none at
/// info, their usual level: the logger leaves it out by the module of
/// grpc-compio that opens it, which another release may rename. The logger is that of the process.
#[compio::test]
async fn test_a_server_opens_no_span_per_call_at_info() {
    if run_alone(
        module_path!(),
        "test_a_server_opens_no_span_per_call_at_info",
    ) {
        return;
    }
    let spans = Spans::default();
    let server = BareServer::start(spans.clone()).await;
    let client = server.client();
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
async fn test_a_server_counts_the_calls() {
    if run_alone(module_path!(), "test_a_server_counts_the_calls") {
        return;
    }
    const CLIENT: &str = "/io.oxia.proto.v1.OxiaClient";
    let server = BareServer::start(Echo).await;
    let client = server.client();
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

/// Opens `calls` calls to `path` on a connection to `address`, cancels them in the same write, and pings:
/// the error code of the GOAWAY that comes before the answer to the ping, if one does. The frames are
/// written by hand, as a client of HTTP/2 doesn't send a call that it cancels at once.
fn cancel_calls(address: SocketAddr, path: &str, calls: u32) -> Option<u32> {
    const HEADERS: u8 = 0x1;
    const RST_STREAM: u8 = 0x3;
    const SETTINGS: u8 = 0x4;
    const PING: u8 = 0x6;
    const GOAWAY: u8 = 0x7;
    const ACK: u8 = 0x1;
    const END_HEADERS: u8 = 0x4;
    const CANCEL: u32 = 0x8;

    let mut headers = Vec::new();
    for (name, value) in [
        (":method", "POST"),
        (":scheme", "http"),
        (":path", path),
        (":authority", "localhost"),
        ("content-type", "application/grpc"),
        ("te", "trailers"),
    ] {
        // A literal that isn't indexed (RFC 7541, 6.2.2), whose lengths fit in 7 bits
        headers.push(0);
        for text in [name, value] {
            headers.push(u8::try_from(text.len()).unwrap());
            headers.extend(text.as_bytes());
        }
    }
    let frame = |kind: u8, flags: u8, stream: u32, payload: &[u8]| {
        let length = u32::try_from(payload.len()).unwrap().to_be_bytes();
        [&length[1..], &[kind, flags], &stream.to_be_bytes(), payload].concat()
    };
    let mut request = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    request.extend(frame(SETTINGS, 0, 0, &[]));
    for call in 0..calls {
        let stream = 2 * call + 1;
        request.extend(frame(HEADERS, END_HEADERS, stream, &headers));
        request.extend(frame(RST_STREAM, 0, stream, &CANCEL.to_be_bytes()));
    }
    request.extend(frame(PING, 0, 0, &[0; 8]));

    let mut connection = TcpStream::connect(address).unwrap();
    let timeout = Some(Duration::from_secs(60));
    connection.set_read_timeout(timeout).unwrap();
    connection.write_all(&request).expect("it takes the calls");
    loop {
        let mut head = [0; 9];
        connection.read_exact(&mut head).expect("it answers");
        let length = u32::from_be_bytes([0, head[0], head[1], head[2]]);
        let mut payload = vec![0; usize::try_from(length).unwrap()];
        connection.read_exact(&mut payload).expect("it answers");
        match (head[3], head[4]) {
            (GOAWAY, _) => return Some(u32::from_be_bytes(payload[4..8].try_into().unwrap())),
            (PING, flags) if flags & ACK != 0 => return None,
            _ => {}
        }
    }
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

/// A server on a port of 127.0.0.1, without the settings of the ports, that counts its calls.
struct BareServer(SlotsHandle);

impl BareServer {
    /// A server that has every call answered by `service`.
    async fn start(service: impl Service + Clone + Send + Sync) -> Self {
        let slots = Slots::new("bare", 1).add_server(move |_: SlotContext| {
            let server = Server::builder().observer(GoMetrics::Server);
            let mut server = server.listen((Ipv4Addr::LOCALHOST, 0).into());
            server.fallback(service.clone())
        });
        let slots = slots.serve();
        slots.ready().await.unwrap();
        BareServer(slots)
    }

    fn client(&self) -> Client {
        let address = self.0.local_addrs()[0].to_string();
        Client::new(build_endpoint(&address, None).unwrap().connect_lazy())
    }

    /// Stops the server, once the calls left have ended.
    async fn close(self) {
        self.0.shutdown();
        self.0.await.unwrap();
    }
}

/// A port of a server.
#[derive(Debug, Clone, Copy)]
enum Port {
    Public,
    Internal,
}

/// The slots of a server that is bound to [`INSTANCE`], with one data slot, as the data server starts
/// them.
struct TestServer {
    data: SlotsHandle<TestData>,
    ctl: SlotHandle<TestCtl>,
    _files: TempDir,
}

impl TestServer {
    /// A server whose ports have `tls`.
    async fn start(tls: TlsOptions) -> Self {
        Self::start_with(tls, AuthOptions::default()).await
    }

    /// A server whose ports have `tls`, and check the tokens of the calls as `auth` says.
    async fn start_with(tls: TlsOptions, auth: AuthOptions) -> Self {
        Self::start_on(GrpcPortConfig {
            bind_address: "127.0.0.1:0".to_owned(),
            tls,
            auth,
        })
        .await
    }

    async fn start_on(port: GrpcPortConfig) -> Self {
        let files = TempDir::new("ports");
        let mut config = Config::default();
        config.server.cores = 1;
        config.storage.wal.dir = files.0.join("wal");
        config.storage.database.dir = files.0.join("db");
        config.feature_flags.authority_validation = Some(false);
        config.fill_defaults();
        let port = GrpcServer::new("test", &port).await.unwrap();
        let (health, calls) = (ServerBridge::new(), ServerBridge::new());
        let factory = ReplicationProviderFactory::default();
        let manifest = new_manifest(Start::Bound, &files.0).await.unwrap().unwrap();
        let instance_id = manifest.shared_instance_id();
        let slot_config = DataSlotConfig::new(config.clone(), FileFs, factory);
        let (shared, assignments) = SharedState::new(&slot_config, instance_id);
        let (ctx, bridge) = (CancellationToken::new(), Bridge::new());
        let ctl = CtlSlots::new(
            ctx.clone(),
            config.into(),
            Arc::clone(&shared.leaders),
            assignments,
            &bridge,
            health.clone(),
            Some((manifest, calls.clone())),
        );
        let (public, internal) = ((port.clone(), health), Some((port, calls)));
        assert!(
            format!("{:?}", public.0)
                .starts_with(&format!("GrpcServer {{ address: {}", public.0.address))
        );
        let data = DataSlots::new(ctx, slot_config, shared, &bridge, public, internal);
        assert!(format!("{data:?}").starts_with("DataSlots { config: DataSlotConfig {"));
        let ((data, _), ctl) = (data.bootstrap(), ctl.bootstrap());
        data.ready().await.unwrap();
        ctl.ready().await.unwrap();
        TestServer {
            data,
            ctl,
            _files: files,
        }
    }

    fn client(&self, port: Port, tls: Option<ClientTlsConfig>) -> Client {
        let address = self.data.local_addrs()[port as usize].to_string();
        Client::new(build_endpoint(&address, tls).unwrap().connect_lazy())
    }

    async fn close(self) {
        self.data.shutdown();
        self.data.await.unwrap();
        self.ctl.shutdown();
        self.ctl.await.unwrap();
    }
}

/// A client that sends and reads the frames of HTTP/2 itself.
struct RawClient(TcpStream);

impl RawClient {
    const SETTINGS: u8 = 4;
    const PING: u8 = 6;
    const WINDOW_UPDATE: u8 = 8;
    /// No frame of HTTP/2 is of this type: the server skips them.
    const UNKNOWN: u8 = 0xf0;

    const ACK: u8 = 1;

    /// Connects, and takes the settings of the server.
    fn connect(address: SocketAddr) -> Self {
        let mut client = RawClient(TcpStream::connect(address).unwrap());
        let timeout = Some(Duration::from_secs(10));
        client.0.set_read_timeout(timeout).unwrap();
        let preface = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
        client.0.write_all(preface).unwrap();
        client.send(Self::SETTINGS, 0, &[]);
        client.next(Self::SETTINGS);
        client.send(Self::SETTINGS, Self::ACK, &[]);
        client
    }

    fn send(&mut self, kind: u8, flags: u8, payload: &[u8]) {
        let length = u32::try_from(payload.len()).unwrap().to_be_bytes();
        let header = [&length[1..], &[kind, flags, 0, 0, 0, 0]].concat();
        self.0.write_all(&[&header, payload].concat()).unwrap();
    }

    /// The payload of the next frame of the type `kind` that is no answer. The others are skipped.
    fn next(&mut self, kind: u8) -> Vec<u8> {
        loop {
            let mut header = [0; 9];
            self.0.read_exact(&mut header).unwrap();
            let length = u32::from_be_bytes([0, header[0], header[1], header[2]]);
            let mut payload = vec![0; length as usize];
            self.0.read_exact(&mut payload).unwrap();
            if header[3..5] == [kind, 0] {
                return payload;
            }
        }
    }
}

/// The header of a call from the cluster.
fn of_instance() -> HeaderMap {
    let name = http::HeaderName::from_static("instance-id");
    HeaderMap::from_iter([(name, HeaderValue::from_static(INSTANCE))])
}
