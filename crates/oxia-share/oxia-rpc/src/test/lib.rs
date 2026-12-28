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

//! A server for the tests of the clients, of this crate and of the others, and the calls that only
//! tests make by the path of a method.

use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::Status;
use grpc_compio::server::{Call, Listener, ListenerOptions, Server, Service};
use grpc_compio::service::CallType;
use grpc_compio::transport::ServerTlsConfig;
use http::HeaderMap;
use oxia_metrics::grpc::GoMetrics;
use oxia_rt::{JoinHandle, spawn};
use oxia_tls::rustls::ServerConfig;
use tokio::sync::oneshot;

use crate::client::{Client, ClientStream};
use crate::grpc::{MAX_GRPC_FRAME_SIZE, MAX_HEADER_LIST_SIZE};

/// A server of a fake service, which takes every call to its port. Dropped, it
/// closes, which nothing waits for.
#[derive(Debug)]
pub struct TestServer {
    port: u16,
    close: oneshot::Sender<()>,
    serving: JoinHandle<()>,
}

impl TestServer {
    /// Starts a server of `service` on a port of 127.0.0.1 that the system
    /// picks.
    pub async fn start<S: Service>(service: Rc<S>) -> TestServer {
        TestServer::start_on(0, service, None).await
    }

    /// Starts a server of `service` on `port` of 127.0.0.1, with TLS if `tls`
    /// configures it.
    ///
    /// # Panics
    ///
    /// If the port is taken.
    pub async fn start_on<S: Service>(
        port: u16,
        service: Rc<S>,
        tls: Option<Arc<ServerConfig>>,
    ) -> TestServer {
        let address = ([127, 0, 0, 1], port).into();
        let listener = Listener::bind(address, ListenerOptions::new()).await;
        let listener = listener.expect("the port is free");
        let port = listener.local_addr().expect("it is bound").port();
        // The windows and the headers of Oxia's servers
        let mut server = Server::builder()
            .initial_stream_window_size(65_535)
            .initial_connection_window_size(65_535)
            .http2_max_header_list_size(MAX_HEADER_LIST_SIZE)
            .http2_soft_max_header_list_size(MAX_HEADER_LIST_SIZE)
            .observer(GoMetrics::Server);
        if let Some(tls) = tls {
            let tls = ServerTlsConfig::from_rustls(tls);
            server = server.tls_config(tls).expect("a valid configuration");
        }
        let router = server.listener(listener).fallback(Shared(service));
        let (close, closed) = oneshot::channel::<()>();
        let serving = spawn(async move {
            let closed = async { drop(closed.await) };
            let served = router.serve_with_shutdown(closed).await;
            served.expect("the socket works");
        });
        TestServer {
            port,
            close,
            serving,
        }
    }

    /// The port that the server listens on.
    #[must_use]
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Stops the server, once the calls left have ended.
    pub async fn close(self) {
        drop(self.close);
        self.serving.await.expect("the server ends");
    }
}

impl Client {
    /// Calls the unary `method` with `request`, as [`open`](Self::open), and
    /// returns the response.
    ///
    /// # Errors
    ///
    /// The status that the call ends with, and `Internal` when the server
    /// answers with no message or more than one.
    pub async fn invoke(
        &self,
        method: &str,
        request: Bytes,
        headers: HeaderMap,
        timeout: Option<Duration>,
    ) -> Result<Bytes, Status> {
        let stream = self.open(method, headers, timeout).await?;
        stream.send_last_message(request).await?;
        stream.single().await
    }
}

impl ClientStream {
    /// Sends `message`, and ends the request.
    ///
    /// # Errors
    ///
    /// As [`send_message`](Self::send_message).
    pub async fn send_last_message(&self, message: Bytes) -> Result<(), Status> {
        self.send_message(message).await?;
        self.close_send();
        Ok(())
    }
}

/// A service that its test looks into while it serves.
struct Shared<S>(Rc<S>);

impl<S: Service> Service for Shared<S> {
    async fn call(&self, mut call: Call) -> Status {
        call.requests
            .set_max_decoding_message_size(MAX_GRPC_FRAME_SIZE);
        self.0.call(call).await
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        self.0.call_type(method)
    }
}
