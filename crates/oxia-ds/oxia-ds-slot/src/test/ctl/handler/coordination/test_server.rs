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
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;

use buffa::Message;
use bytes::Bytes;
use futures_util::stream::poll_fn;
use grpc_compio::Request;
use grpc_compio::client::{Channel, Endpoint, Grpc};
use grpc_compio::routing::{Route, RouteRequest};
use grpc_compio::server::{
    Routes, Server, ServerBridge, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle,
};
use oxia_async::{CancellationToken, Publisher, watch};
use oxia_ds_config::Config;
use oxia_ds_db::tests::Logs;
use oxia_ds_shard::LeaderCount;
use oxia_ds_shard::tests::TempDir;
use oxia_error::Status;
use oxia_proto::replication::HandshakeRequest;
use oxia_proto::services::BytesCodec;
use oxia_rt::{JoinHandle, spawn};
use roble::FileFs;
use tokio::sync::mpsc;

use crate::CtlSlots;
use crate::assignments::Assignments;
use crate::ctl::manifest::Manifest;
use crate::tests::fixtures::{TestCtl, TestData, leading, new_data_slot};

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
    files: TempDir,
}

impl TestServer {
    async fn start() -> Self {
        let bridge = SlotBridge::new();
        let (assignments, latest) = watch();
        let (seen, leaders) = mpsc::unbounded_channel();
        let calls = ServerBridge::new();
        let to_ctl = calls.clone();
        let files = TempDir::new("coordination");
        let dir = files.0.clone();
        let data = Slots::new("data", 1)
            .mailbox(move |_: SlotContext| {
                // Every call crosses to the ctl slot: none reads the instance here
                new_data_slot(
                    CancellationToken::new(),
                    &dir,
                    latest.clone(),
                    Arc::default(),
                    LeaderCount::default(),
                )
            })
            .bridge(&bridge)
            .add_server(move |slot_ctx: SlotContext<TestData>| {
                let watch = watch_leaders(slot_ctx.clone(), seen.clone());
                spawn(watch).detach();
                // Not a port of the data slots, which send only some calls to the ctl slot
                let server = Server::builder().listen((Ipv4Addr::LOCALHOST, 0).into());
                let server = server.route(|_: &RouteRequest<'_>| Route::Bridge);
                server.bridge(&to_ctl).add_routes(Routes::default())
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
            files,
        }
    }

    /// The directory of the `MANIFEST`.
    pub(super) fn database_dir(&self) -> PathBuf {
        self.files.0.join("db")
    }

    /// Starts the ctl slot.
    pub(super) async fn start_ctl(&self) -> SlotHandle<TestCtl> {
        let assignments = self.assignments.take().expect("a server has one ctl slot");
        let manifest = Manifest::open(FileFs, &self.database_dir()).await.unwrap();
        let ctl = CtlSlots::new(
            self.ctx.clone(),
            Config::default().into(),
            Arc::new([LeaderCount::default()]),
            assignments,
            &self.bridge,
            ServerBridge::new(),
            Some((manifest, self.calls.clone())),
        );
        assert_eq!(format!("{ctl:?}"), "CtlSlots { .. }");
        let ctl = ctl.bootstrap();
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
        self.push_of("cluster-a")
    }

    /// The same, as a coordinator of the instance `id`.
    pub(super) fn push_of(&self, id: &'static str) -> Push {
        let (requests, mut sent) = mpsc::unbounded_channel();
        let client = self.client.clone();
        let answer = spawn(async move {
            let mut requests = of_instance(poll_fn(move |cx| sent.poll_recv(cx)));
            let id = id.parse().unwrap();
            requests.metadata_mut().insert("instance-id", id);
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
    let assignments = &slot_ctx.local().assignments;
    let mut last = None;
    loop {
        assignments.changed().await;
        let leader = assignments.leader(1);
        if last != leader {
            let _ = seen.send(String::from_utf8(leader.clone().unwrap_or_default()).unwrap());
            last = leader;
        }
    }
}

/// The logs of the ctl slot, from a process that has no other test ([`run_alone`]): of every thread of it,
/// as the slot has one of its own.
pub(super) struct CtlLogs(Logs);

impl CtlLogs {
    /// Has the process log here.
    pub(super) fn capture() -> Self {
        let logs = Logs::default();
        let writer = logs.clone();
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_target(false)
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .init();
        CtlLogs(logs)
    }

    /// What the services of the ctl slot have logged: the level and the message of each line, without
    /// the span of its call, or the port of its client.
    pub(super) fn lines(&self) -> Vec<String> {
        let logs = self.0.text();
        let lines = logs.lines().filter_map(|line| {
            let (level, _) = line.trim_start().split_once(' ')?;
            let (_, message) = line.split_once("}: ")?;
            // The other lines name no client
            let (before, port) = message.split_once("peer=127.0.0.1:")?;
            let after = port.trim_start_matches(|c: char| c.is_ascii_digit());
            Some(format!("{level} {before}peer=127.0.0.1{after}"))
        });
        lines.collect()
    }
}
