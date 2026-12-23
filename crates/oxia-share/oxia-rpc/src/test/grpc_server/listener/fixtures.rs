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

use std::cell::{Cell, RefCell};
use std::future::{Future, pending, poll_fn};
use std::io::{self, Write};
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use compio_tls::rustls::ServerConfig;
use compio_tls::rustls::pki_types::PrivateKeyDer;
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use http::{HeaderMap, HeaderValue};
use oxia_rt::Runtime;
use rcgen::{CertificateParams, KeyPair};

pub(super) use crate::client::tests::ports;
use crate::grpc::MAX_GRPC_FRAME_SIZE;
use crate::grpc_server::{Call, GrpcServer, Service};
use oxia_auth::{
    AuthError, Authenticated, AuthenticationProvider, METADATA_AUTHORIZATION_KEY, TOKEN_PREFIX,
};
use oxia_error::{Code, Status};

/// A service of the tests, whose methods answer as their names say.
pub(super) struct Echo {
    runtime: Runtime,
    /// What the handlers saw, for the tests to check.
    events: RefCell<Vec<String>>,
    /// Whether the calls of `/test.Echo/Gated` may answer.
    open: Cell<bool>,
    /// The task of the call of `/test.Echo/Gated` that waits.
    gated: RefCell<Option<Waker>>,
}

impl Echo {
    pub(super) fn new(runtime: &Runtime) -> Rc<Echo> {
        Rc::new(Echo {
            runtime: runtime.clone(),
            events: RefCell::default(),
            open: Cell::new(false),
            gated: RefCell::default(),
        })
    }

    pub(super) fn events(&self) -> Vec<String> {
        self.events.borrow().clone()
    }

    /// Lets the calls of `/test.Echo/Gated` answer.
    pub(super) fn open(&self) {
        self.open.set(true);
        if let Some(gated) = self.gated.take() {
            gated.wake();
        }
    }

    async fn serve(&self, mut call: Call) -> Result<(), Status> {
        let method = call.method().to_owned();
        match method.as_str() {
            UNARY => {
                let message = call.requests.single().await?;
                call.responses.send(message).await
            }
            HANG => pending().await,
            HEAD => {
                let deadline = call
                    .deadline()
                    .map(|deadline| deadline - self.runtime.now() > Duration::from_secs(1));
                let x_test = call.metadata().get("x-test");
                let seen = format!("{:?} {x_test:?} {deadline:?}", call.authority());
                self.events.borrow_mut().push(seen);
                let peer = call.peer().map(|peer| peer.ip());
                self.events.borrow_mut().push(format!("{peer:?}"));
                let metadata = call.take_metadata();
                let left = call.metadata().len();
                let seen = format!(
                    "taken {:?}, {left} left, {:?}",
                    metadata.get("x-test"),
                    call.authority()
                );
                self.events.borrow_mut().push(seen);
                Ok(())
            }
            GATED => {
                self.events.borrow_mut().push("gated".to_owned());
                poll_fn(|cx| {
                    if self.open.get() {
                        return Poll::Ready(());
                    }
                    *self.gated.borrow_mut() = Some(cx.waker().clone());
                    Poll::Pending
                })
                .await;
                call.responses.send(Bytes::from("opened")).await
            }
            _ => Err(Status::new(
                Code::Unimplemented,
                format!("unknown method {method}"),
            )),
        }
    }
}

impl Service for Echo {
    async fn call(&self, call: Call) -> Status {
        match self.serve(call).await {
            Ok(()) => Status::new(Code::Ok, ""),
            Err(status) => status,
        }
    }
}

/// The method of [`Echo`] that echoes its request.
pub(super) const UNARY: &str = "/test.Echo/Unary";
/// The method of [`Echo`] that never answers.
pub(super) const HANG: &str = "/test.Echo/Hang";
/// The method of [`Echo`] that records the head of its call.
pub(super) const HEAD: &str = "/test.Echo/Head";
/// The method of [`Echo`] that answers once [`Echo::open`] lets it.
pub(super) const GATED: &str = "/test.Echo/Gated";

/// The configuration of a server of TLS, as `TlsOptions` makes it, with a
/// self-signed key pair made in memory: `TlsOptions` reads its key pair from
/// files through std at each handshake, which compio-sim doesn't simulate, and
/// the tests of `oxia-tls` and of the CLI's `health` cover those files.
pub(super) fn server_tls() -> Arc<ServerConfig> {
    let key = KeyPair::generate().unwrap();
    let params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    let certificate = params.self_signed(&key).unwrap();
    let key = PrivateKeyDer::Pkcs8(key.serialize_der().into());
    // ring's provider, as `TlsOptions` takes, which rustls deprecates for its
    // lack of post-quantum key exchange
    #[allow(deprecated)]
    let provider = Arc::new(compio_tls::rustls::crypto::ring::default_provider());
    let mut config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![certificate.der().clone()], key)
        .unwrap();
    config.alpn_protocols = vec![b"h2".to_vec()];
    Arc::new(config)
}

/// A server of [`Echo`] on `bind_address`.
pub(super) async fn start(runtime: &Runtime, bind_address: &str) -> GrpcServer {
    let service = Echo::new(runtime);
    let started = GrpcServer::start(runtime, "test", bind_address, service, None, None).await;
    started.unwrap()
}

/// An address of 127.0.0.1 for a test that binds it again once its server is
/// closed, and the socket that holds its port until dropped. On Linux, the
/// socket binds a port that the system picks, with `SO_REUSEADDR`, and
/// doesn't listen: no other socket of the system takes the port, as a bind to
/// port 0 and a connect skip a port that a socket has, while a server with
/// `SO_REUSEADDR`, as Go's, binds it beside the socket once the one before is
/// closed. Elsewhere, a second socket on the address needs `SO_REUSEPORT` on
/// both, which a server doesn't set: the address is `127.0.0.1:0`. macOS gives
/// out the ports in turn, so that another socket gets the server's only once it
/// has given out all the others.
pub(super) fn held_address() -> (Option<socket2::Socket>, String) {
    #[cfg(target_os = "linux")]
    {
        let address = std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, 0));
        let socket = socket2::Socket::new(
            socket2::Domain::IPV4,
            socket2::Type::STREAM,
            Some(socket2::Protocol::TCP),
        )
        .unwrap();
        socket.set_reuse_address(true).unwrap();
        socket.bind(&address.into()).unwrap();
        let port = socket.local_addr().unwrap().as_socket().unwrap().port();
        (Some(socket), format!("127.0.0.1:{port}"))
    }
    #[cfg(not(target_os = "linux"))]
    (None, "127.0.0.1:0".to_owned())
}

/// Waits until the server on `port` of 127.0.0.1, which [`held_address`]
/// holds, refuses connections: its close has started. grpc-compio closes the
/// listener and tells each connection to GOAWAY in the same step.
pub(super) async fn until_refused(port: u16) {
    let address = std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, port));
    while compio::net::TcpStream::connect(address).await.is_ok() {}
}

/// grpc-compio's endpoint of the server on `port` of 127.0.0.1.
pub(super) fn endpoint(port: u16) -> Endpoint {
    Endpoint::from_shared(format!("http://127.0.0.1:{port}")).unwrap()
}

/// A channel of grpc-compio's to the server on `port` of 127.0.0.1.
pub(super) fn client(port: u16) -> Channel {
    endpoint(port).connect_lazy()
}

/// Calls `method` on `channel` with `message` and `metadata`, within
/// `timeout`, and returns the messages of its response, or its status.
pub(super) async fn call(
    channel: &Channel,
    method: &str,
    metadata: HeaderMap,
    timeout: Option<Duration>,
    message: &[u8],
) -> Result<Vec<Bytes>, Status> {
    let mut request = grpc_compio::Request::new(());
    *request.metadata_mut() = grpc_compio::metadata::MetadataMap::from_headers(metadata);
    if let Some(timeout) = timeout {
        request.set_timeout(timeout);
    }
    let stream = channel.call(method, request, MAX_GRPC_FRAME_SIZE).await?;
    stream.send_message(Bytes::copy_from_slice(message)).await?;
    stream.close_send();
    let mut messages = Vec::new();
    while let Some(message) = stream.message().await? {
        messages.push(message);
    }
    Ok(messages)
}

/// Calls [`UNARY`] on `channel` with `message`, and returns its answer.
pub(super) async fn unary(channel: &Channel, message: &[u8]) -> Result<Vec<Bytes>, Status> {
    call(channel, UNARY, HeaderMap::new(), None, message).await
}

/// Runs `test` on compio, with the logs written.
pub(super) fn simulate<F, Fut>(test: F)
where
    F: Fn(Runtime) -> Fut + Sync,
    Fut: Future<Output = ()>,
{
    // With a second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(io::sink)
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        Runtime::block_on_compio(test).expect("compio starts");
    });
}

/// Runs `future` on a runtime of compio's, alone among the tests that bind
/// ports: in Go's order, which runs a package's tests one at a time, so that a
/// port that a test frees stays free until it checks it.
pub(super) fn run<F: Future>(future: F) -> F::Output {
    let _ports = ports();
    compio::runtime::Runtime::new().unwrap().block_on(future)
}

/// Waits until `done`, for 10 s at most.
pub(super) async fn until(runtime: &Runtime, mut done: impl FnMut() -> bool) {
    for _ in 0..10_000 {
        if done() {
            return;
        }
        runtime.sleep(Duration::from_millis(1)).await;
    }
    panic!("not done after 10 s");
}

/// The number of servers, or of cores, `n`.
pub(super) fn cores(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

/// The frames that a client of HTTP/2 that names no `:authority` sends, as a
/// proxy of HTTP/1.1 does, for a call of [`HEAD`] with the `host` header
/// `host`, after the preface.
pub(super) fn forwarded_request(host: &[u8]) -> Vec<u8> {
    let mut frames = preface();
    frames.extend(headers(1, HEAD, host));
    frames
}

/// What a client of HTTP/2 sends first: the preface, then an empty SETTINGS.
pub(super) fn preface() -> Vec<u8> {
    let mut frames = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    frames.extend_from_slice(&[0, 0, 0, 4, 0, 0, 0, 0, 0]);
    frames
}

/// The HEADERS of a call of `method` with the `host` header `host`, in
/// literals of HPACK that aren't indexed, which end the stream `id`.
pub(super) fn headers(id: u32, method: &str, host: &[u8]) -> Vec<u8> {
    let mut block = Vec::new();
    for (name, value) in [
        (&b":method"[..], &b"POST"[..]),
        (b":scheme", b"http"),
        (b":path", method.as_bytes()),
        (b"content-type", b"application/grpc"),
        (b"te", b"trailers"),
        (b"host", host),
    ] {
        block.push(0);
        for part in [name, value] {
            block.push(u8::try_from(part.len()).unwrap());
            block.extend_from_slice(part);
        }
    }
    let len = u32::try_from(block.len()).unwrap().to_be_bytes();
    // HEADERS, with END_STREAM and END_HEADERS
    let mut frame = vec![len[1], len[2], len[3], 1, 5];
    frame.extend_from_slice(&id.to_be_bytes());
    frame.extend_from_slice(&block);
    frame
}

/// The RST_STREAM of a client that cancels the call of the stream `id`.
pub(super) fn cancel(id: u32) -> Vec<u8> {
    let mut frame = vec![0, 0, 4, 3, 0];
    frame.extend_from_slice(&id.to_be_bytes());
    // CANCEL
    frame.extend_from_slice(&[0, 0, 0, 8]);
    frame
}

/// Runs `run` with the logs, from the debug level, going to the `Logs` that it
/// takes, without their time.
pub(super) fn logging<T>(run: impl FnOnce(&Logs) -> T) -> T {
    // As in test_db_process_write_logs_operations_at_debug_level: with a
    // second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .without_time()
        .with_ansi(false)
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, || run(&logs))
}

/// The logs that a subscriber writes.
#[derive(Clone, Default)]
pub(super) struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    /// The lines that this module logged, so far.
    pub(super) fn lines(&self) -> Vec<String> {
        let lines = self.all_lines().into_iter();
        lines
            .filter(|line| line.contains(" oxia_rpc::grpc_server::listener"))
            .collect()
    }

    /// The lines logged so far, by any module.
    pub(super) fn all_lines(&self) -> Vec<String> {
        let text = String::from_utf8(self.0.lock().unwrap().clone()).unwrap();
        text.lines()
            .map(|line| line.trim_start().to_owned())
            .collect()
    }

    /// The retries of accepts that grpc-compio logged, so far: it logs no delay.
    #[cfg(target_os = "linux")]
    pub(super) fn retries(&self) -> Vec<String> {
        let lines = self.all_lines().into_iter();
        lines
            .filter(|line| line.contains("accept failed, retrying"))
            .collect()
    }
}

impl Write for Logs {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A provider that takes the token `good` alone.
pub(super) struct TokenProvider;

impl AuthenticationProvider for TokenProvider {
    fn authenticate<'a>(&'a self, _: &'a Runtime, token: &'a str) -> Authenticated<'a> {
        Box::pin(async move {
            match token {
                "good" => Ok("user".to_owned()),
                _ => Err(AuthError::Unauthenticated(
                    "bad token: unauthenticated".to_owned(),
                )),
            }
        })
    }
}

/// Starts a server of `service` whose calls the provider [`TokenProvider`]
/// checks, and a client of it.
pub(super) async fn start_authenticated(
    runtime: &Runtime,
    service: Rc<Echo>,
) -> (GrpcServer, Channel) {
    let provider: Rc<dyn AuthenticationProvider> = Rc::new(TokenProvider);
    let started = GrpcServer::start(
        runtime,
        "test",
        "127.0.0.1:0",
        service,
        None,
        Some(provider),
    );
    let server = started.await.unwrap();
    let channel = client(server.port());
    (server, channel)
}

pub(super) fn with_token(token: &str) -> HeaderMap {
    let mut metadata = HeaderMap::new();
    let token = HeaderValue::try_from(format!("{TOKEN_PREFIX}{token}")).unwrap();
    metadata.insert(METADATA_AUTHORIZATION_KEY, token);
    metadata
}
