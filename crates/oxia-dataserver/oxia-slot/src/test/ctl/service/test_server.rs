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

//! A data slot whose port sends every call to the ctl slot, with a client of the port.

use std::cell::Cell;
use std::future::pending;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use buffa::Message;
use bytes::Bytes;
use futures_util::stream::poll_fn;
use grpc_compio::client::{Channel, Endpoint, Grpc};
use grpc_compio::routing::{Route, RouteRequest};
use grpc_compio::server::{
    Routes, ServerBridge, Slot, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle,
};
use grpc_compio::{BoxError, Request};
use oxia_async::{CancellationToken, Publisher, watch};
use oxia_config::{Config, GrpcPortConfig};
use oxia_db::tests::Logs;
use oxia_error::Status;
use oxia_proto::replication::HandshakeRequest;
use oxia_proto::services::BytesCodec;
use oxia_rt::{JoinHandle, spawn};
use oxia_shard::LeaderCount;
use oxia_shard::tests::TempDir;
use roble::sim::SimFs;
use tokio::sync::mpsc;
use tracing::subscriber::{DefaultGuard, NoSubscriber};

use crate::assignments::Assignments;
use crate::ctl::manifest::Manifest;
use crate::tests::fixtures::{TestCtl, TestData, leading, new_data_slot};
use crate::{GrpcServer, serve_calls};

/// Runs `test` with a server that no handshake has bound yet.
pub(super) async fn run<F: Future<Output = ()>>(test: impl FnOnce(TestServer) -> F) {
    test(TestServer::start().await).await;
}

/// A server of one data slot. Its ctl slot starts with
/// [`start_ctl`](Self::start_ctl): until then, the calls that cross to it wait.
pub(super) struct TestServer {
    data: SlotsHandle<TestData>,
    bridge: SlotBridge<TestCtl, TestData>,
    calls: ServerBridge,
    /// The context of the ctl slot, which the close of the server cancels.
    pub(super) ctx: CancellationToken,
    /// For the ctl slot, until it starts.
    assignments: Cell<Option<Publisher<Arc<Assignments>>>>,
    client: Grpc<Channel>,
    /// The leader of the shard 1 in each version of the assignments that the
    /// data slot sees.
    leaders: mpsc::UnboundedReceiver<String>,
    logs: Logs,
    _wal_dir: TempDir,
}

impl TestServer {
    async fn start() -> Self {
        let bridge = SlotBridge::new();
        let (assignments, latest) = watch();
        let (seen, leaders) = mpsc::unbounded_channel();
        let calls = ServerBridge::new();
        let to_ctl = calls.clone();
        let wal_dir = TempDir::new("coordination");
        let dir = wal_dir.0.clone();
        let port = GrpcPortConfig {
            bind_address: "127.0.0.1:0".to_owned(),
            ..GrpcPortConfig::default()
        };
        let port = GrpcServer::new("internal", &port).await.unwrap();
        let data = Slots::new("data", 1)
            .mailbox(move |_: SlotContext| {
                new_data_slot(&dir, latest.clone(), LeaderCount::default())
            })
            .bridge(&bridge)
            .add_server(move |slot_ctx: SlotContext<TestData>| {
                let watch = watch_leaders(slot_ctx.clone(), seen.clone());
                spawn(watch).detach();
                let (port, to_ctl) = (port.clone(), to_ctl.clone());
                async move {
                    let server = port.build(slot_ctx.local().tasks()).await?;
                    let server = server.route(|_: &RouteRequest<'_>| Route::Bridge);
                    Ok::<_, BoxError>(server.bridge(&to_ctl).add_routes(Routes::default()))
                }
            })
            .serve();
        data.ready().await.unwrap();
        let [address]: [SocketAddr; 1] = data.local_addrs().try_into().unwrap();
        let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
        TestServer {
            data,
            bridge,
            calls,
            ctx: CancellationToken::new(),
            assignments: Cell::new(Some(assignments)),
            client: Grpc::new(endpoint.connect().await.unwrap()),
            leaders,
            logs: Logs::default(),
            _wal_dir: wal_dir,
        }
    }

    /// Starts the ctl slot, which has `start` prepare its disk once it has its `MANIFEST`.
    pub(super) async fn start_ctl(
        &self,
        start: impl FnOnce(&SimFs) + Send + 'static,
    ) -> SlotHandle<TestCtl> {
        let assignments = self.assignments.take().expect("a server has one ctl slot");
        let (ctx, calls, logs) = (self.ctx.clone(), self.calls.clone(), self.logs.clone());
        let ctl = Slot::new("ctl")
            .mailbox(move |_: SlotContext| async move {
                let fs = SimFs::new();
                let manifest = Manifest::open(fs.clone(), Path::new("db")).await?;
                start(&fs);
                Ok::<_, BoxError>(TestCtl::new(
                    ctx,
                    &Config::default().into(),
                    Arc::new([LeaderCount::default()]),
                    Some(manifest),
                    assignments,
                ))
            })
            .bridge(&self.bridge)
            .add_server(move |slot_ctx| {
                let logs = logs.clone();
                let logged = async move {
                    let _logged = capture_logs(&logs);
                    pending::<()>().await;
                };
                spawn(logged).detach();
                serve_calls(slot_ctx, &calls)
            })
            .serve();
        ctl.ready().await.unwrap();
        ctl
    }

    /// Calls the `method` that has one request and one response.
    pub(super) async fn call(
        &self,
        method: &str,
        message: impl Into<Bytes>,
    ) -> Result<Bytes, Status> {
        let path = format!("/replication.OxiaCoordination/{method}");
        let request = of_instance(message.into());
        let response = self.client.unary(request, &path, BytesCodec).await?;
        Ok(response.into_inner())
    }

    /// Shakes hands as a coordinator of the instance `id`.
    pub(super) async fn shake(&self, id: &str) -> Result<Bytes, Status> {
        let request = HandshakeRequest {
            instance_id: id.as_bytes().to_vec(),
            ..Default::default()
        };
        self.call("Handshake", request.encode_to_bytes()).await
    }

    /// Opens a stream that pushes assignments.
    pub(super) fn push(&self) -> Push {
        let (requests, mut sent) = mpsc::unbounded_channel();
        let client = self.client.clone();
        let answer = spawn(async move {
            let requests = of_instance(poll_fn(move |cx| sent.poll_recv(cx)));
            let path = "/replication.OxiaCoordination/PushShardAssignments";
            let response = client.client_streaming(requests, path, BytesCodec).await?;
            Ok(response.into_inner())
        });
        Push { requests, answer }
    }

    /// Waits until the data slot has the assignments that `leader` leads the
    /// shard 1 in, and returns the leaders in those before.
    pub(super) async fn wait_for_leader(&mut self, leader: &str) -> Vec<String> {
        let mut before = Vec::new();
        loop {
            let seen = self.leaders.recv().await.expect("the data slot runs");
            if seen == leader {
                return before;
            }
            before.push(seen);
        }
    }

    /// What the ctl slot has logged: the level and the message of each line,
    /// without the span of its call, or the port of its client.
    pub(super) fn logs(&self) -> Vec<String> {
        let logs = self.logs.text();
        let lines = logs.lines().filter_map(|line| {
            let (level, _) = line.trim_start().split_once(' ').unwrap();
            let (_, message) = line.split_once("}: ").unwrap();
            // Not those of the ctl slot, which name no client
            let (before, port) = message.split_once("peer=127.0.0.1:")?;
            let after = port.trim_start_matches(|c: char| c.is_ascii_digit());
            Some(format!("{level} {before}peer=127.0.0.1{after}"))
        });
        lines.collect()
    }

    /// Stops the data slot, once its calls have ended.
    pub(super) async fn stop(self) {
        self.data.shutdown();
        self.data.await.unwrap();
    }
}

/// A request that names the instance `cluster-a`.
fn of_instance<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    let instance_id = "cluster-a".parse().unwrap();
    request.metadata_mut().insert("instance-id", instance_id);
    request
}

/// A coordinator's stream of assignments, which ends once it is dropped.
pub(super) struct Push {
    requests: mpsc::UnboundedSender<Bytes>,
    answer: JoinHandle<Result<Bytes, Status>>,
}

impl Push {
    /// Pushes `message`. The call may have ended.
    pub(super) fn send(&self, message: impl Into<Bytes>) {
        let _ = self.requests.send(message.into());
    }

    /// Pushes the assignments in which `leader` leads the shard 1.
    pub(super) fn send_leader(&self, leader: &str) {
        self.send(leading(leader).encode_to_bytes());
    }

    /// The answer of the server, which ends the stream itself.
    pub(super) async fn answer(self) -> Result<Bytes, Status> {
        self.answer.await.unwrap()
    }

    /// Ends the stream, and returns the answer.
    pub(super) async fn finish(self) -> Result<Bytes, Status> {
        drop(self.requests);
        self.answer.await.unwrap()
    }
}

/// Sends the leader of the shard 1 in each version that `slot_ctx` gets.
async fn watch_leaders(slot_ctx: SlotContext<TestData>, seen: mpsc::UnboundedSender<String>) {
    let assignments = slot_ctx.local().assignments();
    let mut last = None;
    while !assignments.is_closed() {
        assignments.changed().await;
        let leader = assignments.leader(1);
        if last != leader {
            let _ = seen.send(String::from_utf8(leader.clone().unwrap_or_default()).unwrap());
            last = leader;
        }
    }
}

/// Has the thread log to `logs`, until the guard is dropped.
fn capture_logs(logs: &Logs) -> (tracing::Dispatch, DefaultGuard) {
    // With a second subscriber, each log asks the subscriber of its thread
    let other = tracing::Dispatch::new(NoSubscriber::default());
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_target(false)
        .without_time()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    (other, tracing::subscriber::set_default(subscriber))
}
