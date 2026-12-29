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

//! A server on the thread of a test, for what grpc-compio alone can make: the requests of a stream, and
//! the call that an interceptor gets.

use std::future::poll_fn;
use std::io::Write;
use std::net::{Ipv4Addr, TcpStream};
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Duration;

use grpc_compio::server::{Call, Listener, ListenerOptions, Router, Server, Service};
use grpc_compio::service::{Interceptor, Next};
use oxia_async::CancellationToken;
use oxia_error::Status;
use oxia_rpc::client::{Client, build_endpoint};
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use oxia_rt::{spawn, timeout};
use tokio::sync::Notify;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

/// A server on a port of 127.0.0.1, which stops once it is dropped.
pub(crate) struct LocalServer {
    pub(crate) port: u16,
    ctx: CancellationToken,
}

impl LocalServer {
    /// A server of what `add` adds to it.
    pub(crate) async fn start(add: impl FnOnce(Server) -> Router) -> Self {
        let address = (Ipv4Addr::LOCALHOST, 0).into();
        let listener = Listener::bind(address, ListenerOptions::new()).await;
        let listener = listener.unwrap();
        let port = listener.local_addr().unwrap().port();
        // The windows of the ports: what a stream holds back stays with its client
        let server = Server::builder()
            .initial_stream_window_size(65_535)
            .initial_connection_window_size(65_535);
        let server = add(server.listener(listener));
        let ctx = CancellationToken::new();
        let stopped = ctx.clone().cancelled_owned();
        spawn(async move { server.serve_with_shutdown(stopped).await.unwrap() }).detach();
        LocalServer { port, ctx }
    }

    pub(crate) fn client(&self) -> Client {
        let endpoint = build_endpoint(&format!("127.0.0.1:{}", self.port), None);
        Client::new(endpoint.unwrap().connect_lazy())
    }
}

impl Drop for LocalServer {
    fn drop(&mut self) {
        self.ctx.cancel();
    }
}

/// Tells of each call once its method has run, or waits.
pub(crate) struct Started(pub(crate) Rc<Notify>);

impl Interceptor for Started {
    async fn call(&self, call: Call, next: Next<'_>) -> Status {
        let mut running = pin!(next.run(call));
        let first = poll_fn(|cx| Poll::Ready(running.as_mut().poll(cx))).await;
        self.0.notify_one();
        match first {
            Poll::Ready(status) => status,
            Poll::Pending => running.await,
        }
    }
}

/// What `interceptor` makes of a call of `path` with the header fields `fields`, whose name may be
/// `:authority`: the status, `Ok` if it lets the call in, and how many bytes it allocates, with what
/// grpc-compio does to run it. The call isn't a client's of grpc-compio, which sends its authority only
/// as it should be.
pub(crate) async fn admit(
    interceptor: impl Interceptor,
    path: &str,
    fields: &[(&str, &[u8])],
) -> (Status, u64) {
    let (sender, mut admitted) = unbounded_channel();
    let add = |mut server: Server| {
        let router = server.fallback(Admitted);
        router
            .interceptor(Measured(sender))
            .interceptor(interceptor)
    };
    let server = LocalServer::start(add).await;
    let mut client = TcpStream::connect((Ipv4Addr::LOCALHOST, server.port)).unwrap();
    let mut block = Vec::new();
    let pseudo = [
        (":method", &b"POST"[..]),
        (":scheme", b"http"),
        (":path", path.as_bytes()),
    ];
    let (authority, headers): (Vec<_>, Vec<_>) =
        fields.iter().partition(|(name, _)| *name == ":authority");
    let grpc = [
        ("content-type", &b"application/grpc"[..]),
        ("te", b"trailers"),
    ];
    for (name, value) in pseudo
        .into_iter()
        .chain(authority)
        .chain(grpc)
        .chain(headers)
    {
        // A literal that isn't indexed (RFC 7541, 6.2.2), whose lengths fit in 7 bits
        block.push(0);
        for text in [name.as_bytes(), value] {
            block.push(
                u8::try_from(text.len())
                    .ok()
                    .filter(|&len| len < 127)
                    .unwrap(),
            );
            block.extend_from_slice(text);
        }
    }
    let len = u8::try_from(block.len() >> 8).unwrap();
    client
        .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
        .unwrap();
    // SETTINGS, empty, then HEADERS, with END_STREAM and END_HEADERS, on the stream 1
    client.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).unwrap();
    let head = [0, len, block.len() as u8, 1, 5, 0, 0, 0, 1];
    client.write_all(&[&head, &block[..]].concat()).unwrap();
    let admitted = timeout(Duration::from_secs(10), admitted.recv()).await;
    admitted
        .expect("the call comes to the interceptor")
        .unwrap()
}

/// Lets a call in.
#[derive(Clone)]
struct Admitted;

impl Service for Admitted {
    async fn call(&self, _: Call) -> Status {
        Status::ok("")
    }
}

/// Tells the status of each call, and how many bytes the interceptors after it allocate: none of them waits.
struct Measured(UnboundedSender<(Status, u64)>);

impl Interceptor for Measured {
    async fn call(&self, call: Call, next: Next<'_>) -> Status {
        let mut running = pin!(next.run(call));
        let mut run = |cx: &mut Context<'_>| allocated_bytes(|| running.as_mut().poll(cx));
        let (allocated, Poll::Ready(status)) = poll_fn(|cx| Poll::Ready(run(cx))).await else {
            panic!("an interceptor waits");
        };
        self.0.send((status.clone(), allocated)).unwrap();
        status
    }
}

/// Without jemalloc, nothing counts them.
#[cfg(target_env = "msvc")]
fn allocated_bytes<T>(f: impl FnOnce() -> T) -> (u64, T) {
    (0, f())
}
