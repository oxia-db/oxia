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

use std::cell::RefCell;
use std::net::TcpListener;

use bytes::Bytes;
use grpc_compio::server::{Call, Service};
use grpc_compio::service::CallType;
use grpc_compio::{Code, Status};
use http::{HeaderMap, HeaderValue};
use oxia_auth::{AuthError, Authenticated, METADATA_AUTHORIZATION_KEY, TOKEN_PREFIX};
use oxia_logging::configure_logger;
use oxia_metrics::gather;
use oxia_proto::services::find_call_type;
use oxia_rpc::client::{Client, build_endpoint};
use oxia_rpc::grpc::MAX_GRPC_FRAME_SIZE;
use oxia_rt::JoinHandle;
use oxia_tls::tests::TempDir;
use oxia_tls::{ClientTlsConfig, TlsOptions};
use socket2::{Domain, Socket, Type};
use tokio::sync::oneshot;
use tracing::{Level, Span};

use super::*;

const ECHO: &str = "/io.oxia.proto.v1.OxiaClient/KeepAlive";

/// A message longer than the windows of HTTP/2, and than the 4 MiB that gRPC
/// takes by default.
#[test]
fn test_build_server_takes_large_messages() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, None, None).await;
        let message: Bytes = (0..6 << 20).map(|i: u32| i as u8).collect();
        let client = server.client(None);
        let answered = client.invoke(ECHO, message.clone(), HeaderMap::new(), None);
        assert_eq!(answered.await.unwrap(), message);
        server.close().await;
    });
}

/// A header longer than the 16 KiB that grpc-compio takes by default.
#[test]
fn test_build_server_takes_long_headers() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, None, None).await;
        let token = HeaderValue::try_from("a".repeat(64 << 10)).unwrap();
        let headers = HeaderMap::from_iter([(http::header::AUTHORIZATION, token)]);
        let client = server.client(None);
        let answered = client.invoke(ECHO, Bytes::from("a"), headers, None);
        assert_eq!(answered.await.unwrap(), "a");
        server.close().await;
    });
}

#[test]
fn test_build_server_checks_the_token() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, None, Some(Rc::new(TokenProvider))).await;
        let client = server.client(None);
        for (token, refused) in [
            (Some("good"), None),
            (Some("bad"), Some("bad token")),
            (None, Some("unauthenticated: empty token")),
        ] {
            let mut headers = HeaderMap::new();
            if let Some(token) = token {
                let token = HeaderValue::try_from(format!("{TOKEN_PREFIX}{token}")).unwrap();
                headers.insert(METADATA_AUTHORIZATION_KEY, token);
            }
            let answered = client.invoke(ECHO, Bytes::from("a"), headers, None).await;
            let error = answered.err().map(|status| {
                assert_eq!(status.code(), Code::Unauthenticated);
                status.message().to_owned()
            });
            assert_eq!(error.as_deref(), refused);
        }
        server.close().await;
    });
}

#[test]
fn test_build_server_serves_calls_over_tls() {
    run(|runtime| async move {
        let files = TempDir::new("dsapi-server");
        let tls = files.key_pair("localhost").try_into_server_tls_conf();
        let server = TestServer::start(&runtime, tls.unwrap(), None).await;
        let options = TlsOptions {
            enabled: Some(true),
            insecure_skip_verify: true,
            ..TlsOptions::default()
        };
        let client = server.client(options.try_into_client_tls_conf().unwrap());
        let answered = client.invoke(ECHO, Bytes::from("a"), HeaderMap::new(), None);
        assert_eq!(answered.await.unwrap(), "a");
        server.close().await;
    });
}

/// With the logger of the servers, a call has a span at debug and none at
/// info, their usual level: the logger leaves it out by the module of
/// grpc-compio that opens it, which another release may rename.
#[test]
fn test_build_server_opens_no_span_per_call_at_info() {
    run(|runtime| async move {
        let spans = Spans::default();
        let server = build_server(&runtime, None, None);
        let server = TestServer::serve(&runtime, server, spans.clone()).await;
        let client = server.client(None);
        for level in [Level::DEBUG, Level::INFO] {
            configure_logger(level, false);
            let answered = client.invoke(ECHO, Bytes::new(), HeaderMap::new(), None);
            answered.await.unwrap();
        }
        assert_eq!(*spans.0.borrow(), [true, false]);
        server.close().await;
    });
}

/// A client resets at once the calls that timed out before a loaded server
/// took them up: the server keeps the connection, as grpc-go does.
#[test]
fn test_build_server_keeps_a_client_that_resets_many_calls() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, None, None).await;
        let address = server.address;
        let (sender, received) = oneshot::channel();
        std::thread::spawn(move || sender.send(reset_calls(address, 100)));
        assert_eq!(received.await.unwrap(), None);
        server.close().await;
    });
}

/// Both sides count the calls of Oxia's methods, under Go's names.
#[test]
fn test_calls_are_counted() {
    const CLIENT: &str = "/io.oxia.proto.v1.OxiaClient";
    run(|runtime| async move {
        let server = TestServer::start(&runtime, None, None).await;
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
            runtime.sleep(Duration::from_millis(1)).await;
        }
        server.close().await;
    });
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

/// The address of a bind, as Go's `net.Listen` takes it.
#[test]
fn test_resolve() {
    let any = if maps_ipv4() { "[::]:0" } else { "0.0.0.0:0" };
    run(|_| async {
        for (bind_address, expected) in [
            ("127.0.0.1:0", "127.0.0.1:0"),
            ("localhost:0", "127.0.0.1:0"),
            ("[::1]:", "[::1]:0"),
            (":0", any),
            ("0.0.0.0:0", any),
            ("[::]:0", any),
            ("", any),
        ] {
            let address = resolve("public gRPC", bind_address).await.unwrap();
            assert_eq!(address.to_string(), expected, "{bind_address:?}");
        }
        for (bind_address, why) in [
            ("127.0.0.1", "missing port in address"),
            ("::1:0", "too many colons in address"),
            ("127.0.0.1:x", "invalid port"),
        ] {
            let error = resolve("public gRPC", bind_address).await.unwrap_err();
            assert!(error.to_string().ends_with(why), "{error}");
        }
    });
}

/// A port that is taken fails, as in Go: the sockets of the slots would share
/// it.
#[test]
fn test_resolve_returns_listen_error() {
    run(|_| async {
        let taken = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = taken.local_addr().unwrap().to_string();
        let error = resolve("public gRPC", &address).await.unwrap_err();
        let expected = format!("failed to start the public gRPC server on {address}: ");
        assert!(error.to_string().starts_with(&expected), "{error}");

        // It leaves the port free
        drop(taken);
        for _ in 0..2 {
            resolve("public gRPC", &address).await.unwrap();
        }
    });
}

fn run<F: Future<Output = ()>>(test: impl FnOnce(Runtime) -> F) {
    Runtime::block_on_compio(test).unwrap();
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

/// Opens `calls` calls to the server at `address` and resets them, all in one
/// write, as a client does whose calls time out together, then pings: the
/// error code of the GOAWAY that the server sends before it answers the ping,
/// if it does. The frames are written by hand, as no HTTP/2 client of the
/// workspace can reset a stream before the server takes it up.
fn reset_calls(address: SocketAddr, calls: u32) -> Option<u32> {
    const HEADERS: u8 = 0x1;
    const RST_STREAM: u8 = 0x3;
    const SETTINGS: u8 = 0x4;
    const PING: u8 = 0x6;
    const GOAWAY: u8 = 0x7;
    const END_HEADERS: u8 = 0x4;
    const ACK: u8 = 0x1;
    const CANCEL: u32 = 0x8;

    let mut request = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    request.extend(frame(SETTINGS, 0, 0, &[]));
    for call in 0..calls {
        let stream = 2 * call + 1;
        request.extend(frame(HEADERS, END_HEADERS, stream, &call_headers()));
        request.extend(frame(RST_STREAM, 0, stream, &CANCEL.to_be_bytes()));
    }
    request.extend(frame(PING, 0, 0, &[0; 8]));
    let mut connection = std::net::TcpStream::connect(address).unwrap();
    connection
        .set_read_timeout(Some(Duration::from_secs(60)))
        .unwrap();
    io::Write::write_all(&mut connection, &request).unwrap();
    loop {
        let mut head = [0; 9];
        io::Read::read_exact(&mut connection, &mut head).unwrap();
        let length = u32::from_be_bytes([0, head[0], head[1], head[2]]);
        let mut payload = vec![0; usize::try_from(length).unwrap()];
        io::Read::read_exact(&mut connection, &mut payload).unwrap();
        match (head[3], head[4]) {
            (GOAWAY, _) => return Some(u32::from_be_bytes(payload[4..8].try_into().unwrap())),
            (PING, flags) if flags & ACK != 0 => return None,
            _ => {}
        }
    }
}

/// An HTTP/2 frame of `kind` on `stream`.
fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let length = u32::try_from(payload.len()).unwrap().to_be_bytes();
    let mut frame = length[1..].to_vec();
    frame.extend([kind, flags]);
    frame.extend(stream.to_be_bytes());
    frame.extend(payload);
    frame
}

/// The HPACK block of the headers of a call of [`ECHO`]: every field a literal
/// that isn't indexed, so each block stands alone.
fn call_headers() -> Vec<u8> {
    // `:method: POST` and `:scheme: http`, from the static table
    let mut block = vec![0x83, 0x86];
    for (name_index, value) in [
        (&[0x04][..], ECHO),
        (&[0x01], "localhost"),
        (&[0x0f, 0x10], "application/grpc"),
    ] {
        block.extend(name_index);
        block.push(u8::try_from(value.len()).unwrap());
        block.extend(value.as_bytes());
    }
    block.extend([0x00, 2]);
    block.extend(b"te");
    block.push(8);
    block.extend(b"trailers");
    block
}

/// Answers each message of a call with itself, three times for `RangeScan`,
/// and refuses those of `Write`.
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
struct Spans(Rc<RefCell<Vec<bool>>>);

impl Service for Spans {
    async fn call(&self, mut call: Call) -> Status {
        self.0.borrow_mut().push(!Span::current().is_disabled());
        let answered = call.responses.send_message(Bytes::new()).await;
        answered.err().unwrap_or_else(|| Status::ok(""))
    }
}

/// A provider that takes the token `good` alone.
struct TokenProvider;

impl AuthenticationProvider for TokenProvider {
    fn authenticate<'a>(&'a self, _: &'a Runtime, token: &'a str) -> Authenticated<'a> {
        Box::pin(async move {
            match token {
                "good" => Ok("user".to_owned()),
                _ => Err(AuthError::Unauthenticated("bad token".to_owned())),
            }
        })
    }
}

/// A server whose socket fails for good says why, and its slot stops: here on a
/// socket that doesn't listen.
#[test]
fn test_build_server_fails_when_its_socket_fails() {
    run(|runtime| async move {
        let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        socket.bind(&address.into()).unwrap();
        let listener = Listener::from_std(socket.into()).unwrap();
        let mut server = build_server(&runtime, None, None).listener(listener);
        assert!(server.fallback(Echo).serve().await.is_err());
    });
}

/// A server on a port of 127.0.0.1.
struct TestServer {
    address: SocketAddr,
    close: oneshot::Sender<()>,
    serving: JoinHandle<()>,
}

impl TestServer {
    /// A server of [`Echo`].
    async fn start(
        runtime: &Runtime,
        tls: Option<Arc<ServerConfig>>,
        authentication: Option<Rc<dyn AuthenticationProvider>>,
    ) -> TestServer {
        let server = build_server(runtime, tls, authentication);
        TestServer::serve(runtime, server, Echo).await
    }

    async fn serve(runtime: &Runtime, server: Server, service: impl Service) -> TestServer {
        let address = SocketAddr::from(([127, 0, 0, 1], 0));
        let listener = Listener::bind(address, ListenerOptions::new());
        let listener = listener.await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = server.listener(listener).fallback(service);
        let (close, closed) = oneshot::channel();
        let serving = runtime.spawn(async move {
            let closed = async { drop(closed.await) };
            router.serve_with_shutdown(closed).await.unwrap();
        });
        TestServer {
            address,
            close,
            serving,
        }
    }

    fn client(&self, tls: Option<ClientTlsConfig>) -> Client {
        let endpoint = build_endpoint(&self.address.to_string(), tls).unwrap();
        Client::new(endpoint.connect_lazy())
    }

    /// Stops the server, once the calls left have ended.
    async fn close(self) {
        drop(self.close);
        self.serving.await;
    }
}
