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
//! A server of the tests, on the thread of the test: grpc-compio's, with the
//! settings of Oxia's ports, and one service that takes every call.

use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;

use compio_tls::rustls::ServerConfig;
use grpc_compio::Status;
use grpc_compio::server::{Call, Listener, ListenerOptions, RequestSettings, Service};
use grpc_compio::service::CallType;
use oxia_auth::AuthenticationProvider;
use oxia_rt::{JoinHandle, Runtime};
use tokio::sync::oneshot;

/// A server on a port of 127.0.0.1. Dropped, it stops at once.
#[derive(Debug)]
pub struct TestServer {
    port: u16,
    close: oneshot::Sender<()>,
    serving: JoinHandle<()>,
}

/// A service that the test keeps too.
struct Kept<S>(Rc<S>);

impl<S: Service> Service for Kept<S> {
    async fn call(&self, call: Call) -> Status {
        self.0.call(call).await
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        self.0.call_type(method)
    }

    fn request_settings(&self) -> RequestSettings {
        self.0.request_settings()
    }
}

impl TestServer {
    /// Serves the calls of a port that the system picks with `service`.
    pub async fn start(runtime: &Runtime, service: Rc<impl Service>) -> TestServer {
        TestServer::start_with(runtime, "127.0.0.1:0", service, None, None).await
    }

    /// Serves the calls of `address` with `service`, over `tls` if any, and
    /// checks their tokens with `authentication`.
    pub async fn start_with(
        runtime: &Runtime,
        address: &str,
        service: Rc<impl Service>,
        tls: Option<Arc<ServerConfig>>,
        authentication: Option<Rc<dyn AuthenticationProvider>>,
    ) -> TestServer {
        let address: SocketAddr = address.parse().unwrap();
        let listener = Listener::bind(address, ListenerOptions::new());
        let listener = listener.await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let router = crate::server::build_server(runtime, tls, authentication)
            .listener(listener)
            .fallback(Kept(service));
        let (close, closed) = oneshot::channel();
        let serving = runtime.spawn(async move {
            let closed = async { drop(closed.await) };
            router.serve_with_shutdown(closed).await.unwrap();
        });
        TestServer {
            port,
            close,
            serving,
        }
    }

    /// The port that the server listens on.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Stops the server, once the calls left have ended.
    pub async fn close(self) {
        drop(self.close);
        self.serving.await;
    }
}
