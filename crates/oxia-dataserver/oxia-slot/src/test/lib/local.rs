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
//! the call that a layer gets.

use std::future::poll_fn;
use std::net::Ipv4Addr;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use grpc_compio::server::{Call, Listener, ListenerOptions, Router, Server};
use grpc_compio::service::{Layer, Next};
use oxia_async::CancellationToken;
use oxia_error::Status;
use oxia_rpc::client::{Client, build_endpoint};
use oxia_rt::spawn;
use tokio::sync::Notify;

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

impl Layer for Started {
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
