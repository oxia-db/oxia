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

use buffa::Message;
use grpc_compio::Status;
use grpc_compio::server::{Call, Service};
use oxia_proto::grpc::health::v1::HealthCheckResponse;
use oxia_proto::grpc::health::v1::health_check_response::ServingStatus;
use oxia_rt::Runtime;
use tokio::sync::watch;

use super::*;
use crate::test_server::TestServer;

const ECHO: &str = "/test/Echo";
const NOTHING: &str = "/test/Nothing";
const TWICE: &str = "/test/Twice";
const HANG: &str = "/test/Hang";

/// A service whose methods answer as their names say, and whose health is
/// `health`, if it has any.
struct Fake {
    health: Option<watch::Receiver<ServingStatus>>,
    seen: RefCell<Vec<String>>,
}

impl Fake {
    fn new(health: Option<watch::Receiver<ServingStatus>>) -> Rc<Self> {
        Rc::new(Fake {
            health,
            seen: RefCell::default(),
        })
    }

    async fn serve(&self, mut call: Call) -> Result<(), Status> {
        let path = call.path().to_owned();
        if path == "/grpc.health.v1.Health/Watch" {
            let Some(mut health) = self.health.clone() else {
                return Err(Status::unimplemented(""));
            };
            loop {
                let status = *health.borrow_and_update();
                let response = HealthCheckResponse {
                    status: status.into(),
                    ..Default::default()
                };
                call.responses
                    .send_message(response.encode_to_bytes())
                    .await?;
                if health.changed().await.is_err() {
                    return Ok(());
                }
            }
        }
        let header = call.headers().get("x-test");
        let header = header.map(|value| value.to_str().unwrap().to_owned());
        self.seen.borrow_mut().extend(header);
        let message = call.requests.single().await?;
        match path.as_str() {
            HANG => std::future::pending().await,
            NOTHING => {}
            TWICE => {
                call.responses.send_message(message.clone()).await?;
                call.responses.send_message(message).await?;
            }
            _ => call.responses.send_message(message).await?,
        }
        Ok(())
    }
}

impl Service for Fake {
    async fn call(&self, call: Call) -> Status {
        self.serve(call)
            .await
            .err()
            .unwrap_or_else(|| Status::ok(""))
    }
}

fn run<F: Future<Output = ()>>(test: impl FnOnce(Runtime) -> F) {
    Runtime::block_on_compio(test).unwrap();
}

fn target_of(server: &TestServer) -> String {
    format!("127.0.0.1:{}", server.port())
}

async fn call(client: &Client, method: &str) -> Result<Bytes, Code> {
    let timeout = Some(Duration::from_secs(5));
    let answered = client.invoke(method, Bytes::from("a"), HeaderMap::new(), timeout);
    answered.await.map_err(|status| status.code())
}

#[test]
fn test_client_invoke() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, Fake::new(None)).await;
        let pool = ClientPool::new(None, None);
        let client = pool.connect(&target_of(&server)).unwrap();
        assert_eq!(call(&client, ECHO).await, Ok(Bytes::from("a")));
        // One response, no more and no less
        assert_eq!(call(&client, NOTHING).await, Err(Code::Internal));
        assert_eq!(call(&client, TWICE).await, Err(Code::Internal));

        let timeout = Some(Duration::from_millis(20));
        let late = client.invoke(HANG, Bytes::new(), HeaderMap::new(), timeout);
        assert_eq!(late.await.unwrap_err().code(), Code::DeadlineExceeded);
        server.close().await;
    });
}

/// The pool asks for its headers at each call.
#[test]
fn test_client_pool_adds_its_headers() {
    run(|runtime| async move {
        let fake = Fake::new(None);
        let server = TestServer::start(&runtime, Rc::clone(&fake)).await;
        let calls = Rc::new(Cell::new(0));
        let headers: HeadersOf = Rc::new(move || {
            calls.set(calls.get() + 1);
            vec![("x-test", calls.get().to_string())]
        });
        let pool = ClientPool::new(None, Some(headers));
        let client = pool.connect(&target_of(&server)).unwrap();
        for _ in 0..2 {
            call(&client, ECHO).await.unwrap();
        }
        assert_eq!(fake.seen.take(), ["1", "2"]);

        let malformed: HeadersOf = Rc::new(|| vec![("x-test", "\n".to_owned())]);
        let pool = ClientPool::new(None, Some(malformed));
        let client = pool.connect(&target_of(&server)).unwrap();
        assert_eq!(call(&client, ECHO).await, Err(Code::Internal));
        server.close().await;
    });
}

#[test]
fn test_client_pool_refuses_malformed_targets() {
    let pool = ClientPool::new(None, None);
    let client = pool.connect("tls://localhost:1").unwrap();
    assert_eq!(format!("{client:?}"), "Client { .. }");
    assert_eq!(format!("{pool:?}"), "ClientPool { channels: 1, .. }");
    // No name of a certificate
    let status = pool.connect("tls://a..b:1").unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    for target in [
        "",
        "localhost",
        "http://localhost:1",
        "a@localhost:1",
        "a b:1",
    ] {
        let status = pool.connect(target).unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument, "{target}");
    }
}

/// A channel dials again once its server is back.
#[test]
fn test_client_reconnects_to_a_restarted_server() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, Fake::new(None)).await;
        let target = target_of(&server);
        let pool = ClientPool::new(None, None);
        let client = pool.connect(&target).unwrap();
        call(&client, ECHO).await.unwrap();
        server.close().await;
        assert_eq!(call(&client, ECHO).await, Err(Code::Unavailable));

        let server = TestServer::start_with(&runtime, &target, Fake::new(None), None, None).await;
        let again = async {
            while call(&client, ECHO).await.is_err() {
                runtime.sleep(Duration::from_millis(10)).await;
            }
        };
        runtime
            .timeout(Duration::from_secs(10), again)
            .await
            .unwrap();
        server.close().await;
    });
}

/// The calls fail while the server says that it doesn't serve, and go once it
/// does again.
#[test]
fn test_client_pool_watches_the_health() {
    run(|runtime| async move {
        let (health, watched) = watch::channel(ServingStatus::SERVING);
        let server = TestServer::start(&runtime, Fake::new(Some(watched))).await;
        let pool = ClientPool::new(None, None);
        let client = pool.connect(&target_of(&server)).unwrap();
        for (status, expected) in [
            (ServingStatus::SERVING, Ok(Bytes::from("a"))),
            (ServingStatus::NOT_SERVING, Err(Code::Unavailable)),
            (ServingStatus::SERVING, Ok(Bytes::from("a"))),
        ] {
            health.send_replace(status);
            let applied = async {
                while call(&client, ECHO).await != expected {
                    runtime.sleep(Duration::from_millis(5)).await;
                }
            };
            let applied = runtime.timeout(Duration::from_secs(10), applied).await;
            assert!(applied.is_ok(), "{status:?}");
        }
        pool.close();
        drop(health);
        server.close().await;
    });
}

#[test]
fn test_client_pool_close_ends_the_calls() {
    run(|runtime| async move {
        let server = TestServer::start(&runtime, Fake::new(None)).await;
        let pool = ClientPool::new(None, None);
        let client = pool.connect(&target_of(&server)).unwrap();
        let stream = client.open(HANG, HeaderMap::new(), None).await.unwrap();
        stream.send_last_message(Bytes::new()).await.unwrap();
        runtime.sleep(Duration::from_millis(20)).await;
        pool.close();
        assert_eq!(stream.message().await.unwrap_err().code(), Code::Cancelled);
        assert_eq!(call(&client, ECHO).await, Err(Code::Cancelled));
        server.close().await;
    });
}
