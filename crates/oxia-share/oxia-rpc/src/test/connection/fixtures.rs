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
use std::future::{Future, pending};
use std::io;
use std::rc::Rc;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use buffa::Message;
use bytes::Bytes;
use http::HeaderMap;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_proto::grpc::health::v1::{HealthCheckRequest, HealthCheckResponse};
use oxia_proto::io::oxia::proto::v1::GetRequest;
use oxia_rt::Runtime;

use crate::connection::Connection;
use crate::connection::client_stream::decode;
use crate::grpc_server::{Call, GrpcServer, Service};
use oxia_error::ProtocolError;
use oxia_error::{Code, Status};

/// The unary method of [`Fake`], which echoes its request.
pub(crate) const UNARY: &str = "/test.Fake/Unary";
/// The method of [`Fake`] that echoes each message of its request.
pub(super) const BIDI: &str = "/test.Fake/Bidi";
/// The method of [`Fake`] that never answers.
pub(super) const HANG: &str = "/test.Fake/Hang";
/// The method of [`Fake`] that records the metadata of its request.
pub(super) const METADATA: &str = "/test.Fake/Metadata";
/// The method of [`Fake`] that counts the messages of its request, taking them
/// one at a time and pausing after each hundred: a handler that is slower than
/// its client.
pub(super) const COUNT: &str = "/test.Fake/Count";

/// What [`Fake`] answers to the checks of its health.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Health {
    Serving,
    NotServing,
    /// Fails this many checks, then serves.
    Failing(u32),
    /// Never answers.
    Blocking,
    /// Doesn't implement the checks.
    Unimplemented,
}

/// A service of the tests: the health service, and methods that answer as
/// their names say.
pub(crate) struct Fake {
    pub(crate) health: Cell<Health>,
    events: RefCell<Vec<String>>,
}

impl Fake {
    pub(crate) fn new() -> Rc<Fake> {
        Rc::new(Fake {
            health: Cell::new(Health::Serving),
            events: RefCell::default(),
        })
    }

    pub(crate) fn events(&self) -> Vec<String> {
        self.events.borrow().clone()
    }

    fn push(&self, event: &str) {
        self.events.borrow_mut().push(event.to_owned());
    }

    async fn serve(&self, mut call: Call) -> Result<(), Status> {
        let method = call.method().to_owned();
        match method.as_str() {
            "/grpc.health.v1.Health/Check" => self.check(call).await,
            UNARY => {
                let message = call.requests.single().await?;
                call.responses.send(message).await
            }
            "/test.Fake/Fail" => {
                call.requests.single().await?;
                Err(ProtocolError::InvalidTerm.into())
            }
            "/test.Fake/Percent" => Err(Status::new(Code::Aborted, "100% \u{2713}")),
            "/test.Fake/Empty" => call.requests.single().await.map(drop),
            "/test.Fake/Twice" => {
                let message = call.requests.single().await?;
                call.responses.send(message.clone()).await?;
                call.responses.send(message).await
            }
            "/test.Fake/Collect" => {
                let mut key = Vec::new();
                while let Some(message) = call.requests.next().await? {
                    key.extend(decode::<GetRequest>(&message)?.key);
                }
                let response = GetRequest {
                    key,
                    ..Default::default()
                };
                call.responses.send(response.encode_to_bytes()).await
            }
            BIDI => {
                while let Some(message) = call.requests.next().await? {
                    call.responses.send(message).await?;
                }
                Ok(())
            }
            HANG => {
                let _ends = Ends(self, "hang ended");
                pending().await
            }
            COUNT => {
                let mut count = 0usize;
                while call.requests.next().await?.is_some() {
                    count += 1;
                    if count.is_multiple_of(100) {
                        Runtime::compio().sleep(Duration::from_millis(1)).await;
                    }
                }
                call.responses.send(Bytes::from(count.to_string())).await
            }
            METADATA => {
                let metadata = call.metadata();
                let value = |name| metadata.get(name).map(|value| value.to_str().unwrap());
                // Whether the call has a deadline of at most its 60 s
                let deadline = call
                    .deadline()
                    .map(|deadline| deadline - Runtime::compio().now() <= Duration::from_secs(60));
                let seen = format!(
                    "{:?} {:?} {:?}",
                    value("shard-id"),
                    value("instance-id"),
                    deadline,
                );
                self.push(&seen);
                call.requests.single().await?;
                call.responses.send(Bytes::new()).await
            }
            _ => Err(Status::new(
                Code::Unimplemented,
                format!("unknown method {method}"),
            )),
        }
    }

    async fn check(&self, mut call: Call) -> Result<(), Status> {
        decode::<HealthCheckRequest>(&call.requests.single().await?)?;
        let status = match self.health.get() {
            Health::Serving => ServingStatus::SERVING,
            Health::NotServing => ServingStatus::NOT_SERVING,
            Health::Failing(0) => {
                self.health.set(Health::Serving);
                ServingStatus::SERVING
            }
            Health::Failing(left) => {
                self.health.set(Health::Failing(left - 1));
                return Err(Status::new(Code::DeadlineExceeded, "health check too slow"));
            }
            Health::Blocking => {
                self.push("check");
                let _ends = Ends(self, "check ended");
                return pending().await;
            }
            Health::Unimplemented => {
                return Err(Status::new(Code::Unimplemented, "unknown service"));
            }
        };
        let response = HealthCheckResponse {
            status: status.into(),
            ..Default::default()
        };
        call.responses.send(response.encode_to_bytes()).await
    }
}

impl Service for Fake {
    async fn call(&self, call: Call) -> Status {
        match self.serve(call).await {
            Ok(()) => Status::new(Code::Ok, ""),
            Err(status) => status,
        }
    }
}

/// Records an event when dropped.
struct Ends<'a>(&'a Fake, &'static str);

impl Drop for Ends<'_> {
    fn drop(&mut self) {
        self.0.push(self.1);
    }
}

/// Runs `test` on compio, with the logs written.
pub(crate) fn run<F, Fut>(test: F)
where
    F: Fn(Runtime) -> Fut + Sync,
    Fut: Future<Output = ()>,
{
    logging(|| Runtime::block_on_compio(test).expect("compio starts"));
}

/// Runs `run` with the logs, from the debug level, going nowhere: so that
/// they are written.
pub(crate) fn logging<T>(run: impl FnOnce() -> T) -> T {
    // As in the tests of the listener: with a second subscriber, each log
    // asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(io::sink)
        .finish();
    tracing::subscriber::with_default(subscriber, run)
}

/// Held by the tests that need a port that they free to stay free, and by those
/// that spawn a process: until the child runs its program, it has copies of this
/// process's sockets, so that a port that is freed meanwhile stays bound.
pub(crate) fn ports() -> MutexGuard<'static, ()> {
    static PORTS: Mutex<()> = Mutex::new(());
    PORTS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Starts a server of `fake` on a port of 127.0.0.1.
pub(crate) async fn start(runtime: &Runtime, fake: &Rc<Fake>) -> GrpcServer {
    start_service(runtime, Rc::clone(fake)).await
}

/// Starts a server of `service` on a port of 127.0.0.1.
async fn start_service<S: Service>(runtime: &Runtime, service: Rc<S>) -> GrpcServer {
    let started = GrpcServer::start(runtime, "test", "127.0.0.1:0", service, None, None).await;
    started.unwrap()
}

/// A server, and its fake.
pub(super) struct ServerOf(pub(super) GrpcServer, pub(super) Rc<Fake>);

impl ServerOf {
    pub(super) fn target(&self) -> String {
        format!("127.0.0.1:{}", self.0.port())
    }

    pub(super) async fn close(self) {
        self.0.close().await;
    }
}

/// Starts a server of a new [`Fake`], and a connection to it.
pub(super) async fn serve(runtime: &Runtime) -> (ServerOf, Rc<Connection>) {
    let fake = Fake::new();
    let server = ServerOf(start(runtime, &fake).await, fake);
    let connection = connect(runtime, &server.target());
    (server, connection)
}

/// A connection to `target`, whose failure does nothing.
pub(super) fn connect(runtime: &Runtime, target: &str) -> Rc<Connection> {
    Connection::new(runtime, target, None, None, Rc::new(|_| {})).unwrap()
}

/// Calls `method` of [`Fake`] with an empty request.
pub(super) async fn invoke(connection: &Connection, method: &str) -> Result<Bytes, Status> {
    connection
        .invoke(method, Bytes::new(), HeaderMap::new(), None)
        .await
}

/// Waits until `done`, for 10 s at most.
pub(crate) async fn until(runtime: &Runtime, mut done: impl FnMut() -> bool) {
    for _ in 0..10_000 {
        if done() {
            return;
        }
        runtime.sleep(Duration::from_millis(1)).await;
    }
    panic!("not done after 10 s");
}

/// Calls [`UNARY`] on `connection` until it answers, for 3 s at most: about
/// gRPC's backoff of a redial, 1 s with a jitter of 20%.
pub(super) async fn until_answered(runtime: &Runtime, connection: &Connection) {
    for _ in 0..300 {
        if invoke(connection, UNARY).await.is_ok() {
            return;
        }
        runtime.sleep(Duration::from_millis(10)).await;
    }
    panic!("no answer after 3 s");
}
