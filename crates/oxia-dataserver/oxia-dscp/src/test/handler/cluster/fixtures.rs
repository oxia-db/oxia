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

//! A data slot and a ctl slot, with a client of the coordinator's service, which
//! the tests implement with the handlers alone.

use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::rc::Rc;

use buffa::Message;
use bytes::Bytes;
use futures_util::stream::poll_fn;
use grpc_compio::client::{Channel, Endpoint, Grpc};
use grpc_compio::codec::Streaming;
use grpc_compio::server::{Server, Slot, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle};
use grpc_compio::{BoxError, Request, Response};
use oxia_db::tests::Logs;
use oxia_dsdp::controller::shard_director::tests::Env;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpcProvider;
use oxia_error::Status;
use oxia_proto::io::oxia::proto::v1::{
    NamespaceShardsAssignment, ShardAssignment, ShardAssignments,
};
use oxia_proto::replication::HandshakeRequest;
use oxia_proto::services::BytesCodec;
use oxia_proto::services::replication::oxia_coordination_server::{
    OxiaCoordination, OxiaCoordinationServer,
};
use oxia_rt::{JoinHandle, Runtime};
use roble::sim::SimFs;
use tokio::sync::mpsc;
use tracing::subscriber::{DefaultGuard, NoSubscriber};

use crate::handler::{get_info, handshake, push_shard_assignments};
use crate::manifest::Manifest;
use crate::slots::{CtlSlot, Data};

type TestCtl = CtlSlot<SimFs, ReplicationRpcProvider>;
type TestData = Data<SimFs, ReplicationRpcProvider>;

/// Runs `test` with a server that no handshake has bound yet.
pub(super) fn run<F: Future<Output = ()>>(test: impl FnOnce(TestServer) -> F) {
    Runtime::block_on_compio(|runtime| async move {
        test(TestServer::start(runtime).await).await;
    })
    .unwrap();
}

/// A server of one data slot. Its ctl slot starts with
/// [`start_ctl`](Self::start_ctl): until then, what is mailed to it waits.
pub(super) struct TestServer {
    runtime: Runtime,
    pub(super) data: SlotsHandle<TestData>,
    bridge: SlotBridge<TestCtl, TestData>,
    client: Grpc<Channel>,
    /// The leader of the shard 1 in each version of the assignments that the
    /// data slot sees.
    leaders: mpsc::UnboundedReceiver<String>,
    logs: Logs,
}

impl TestServer {
    async fn start(runtime: Runtime) -> Self {
        let bridge = SlotBridge::new();
        let (seen, leaders) = mpsc::unbounded_channel();
        let logs = Logs::default();
        let slot_logs = logs.clone();
        let data = Slots::new("data", 1)
            .mailbox(|_: SlotContext| {
                let director = Env::new(Runtime::compio()).director;
                TestData::new(director, Rc::default(), Rc::default())
            })
            .bridge(&bridge)
            .add_server(move |slot_ctx: SlotContext<TestData>| {
                let watch = watch_leaders(slot_ctx.clone(), seen.clone());
                Runtime::compio().spawn(watch).detach();
                let service = Coordination {
                    slot_ctx,
                    _logged: capture_logs(&slot_logs),
                };
                let mut server = Server::builder().listen((Ipv4Addr::LOCALHOST, 0).into());
                async move { Ok(server.add_service(OxiaCoordinationServer::new(service))) }
            })
            .serve();
        data.ready().await.unwrap();
        let [address]: [SocketAddr; 1] = data.local_addrs().try_into().unwrap();
        let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
        TestServer {
            runtime,
            data,
            bridge,
            client: Grpc::new(endpoint.connect().await.unwrap()),
            leaders,
            logs,
        }
    }

    /// Starts the ctl slot. The `failed_op`th operation on the disk from then
    /// on fails, if there is one.
    pub(super) async fn start_ctl(&self, failed_op: Option<u64>) -> SlotHandle<TestCtl> {
        let ctl = Slot::new("ctl")
            .mailbox(move |_: SlotContext| async move {
                let fs = SimFs::new();
                let manifest = Manifest::open(fs.clone(), Path::new("db")).await?;
                if let Some(op) = failed_op {
                    fs.fail_at(op);
                }
                Ok::<_, BoxError>(TestCtl::new(1, Some(manifest)))
            })
            .bridge(&self.bridge)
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
        let request = Request::new(message.into());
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
        let answer = self.runtime.spawn(async move {
            let requests = Request::new(poll_fn(move |cx| sent.poll_recv(cx)));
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

    /// What the data slot has logged: the level and the message of each line,
    /// without the span of its call, or the port of its client.
    pub(super) fn logs(&self) -> Vec<String> {
        let logs = self.logs.text();
        let lines = logs.lines().map(|line| {
            let (level, _) = line.trim_start().split_once(' ').unwrap();
            let (_, message) = line.split_once("}: ").unwrap();
            let (before, port) = message.split_once("peer=127.0.0.1:").unwrap();
            let after = port.trim_start_matches(|c: char| c.is_ascii_digit());
            format!("{level} {before}peer=127.0.0.1{after}")
        });
        lines.collect()
    }

    /// Stops the data slot, once its calls have ended.
    pub(super) async fn stop(self) {
        self.data.shutdown();
        self.data.await.unwrap();
    }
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
        self.answer.await
    }

    /// Ends the stream, and returns the answer.
    pub(super) async fn finish(self) -> Result<Bytes, Status> {
        drop(self.requests);
        self.answer.await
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
pub(super) fn capture_logs(logs: &Logs) -> (tracing::Dispatch, DefaultGuard) {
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

/// The service of the coordinator, for the calls for the whole server.
struct Coordination {
    slot_ctx: SlotContext<TestData>,
    _logged: (tracing::Dispatch, DefaultGuard),
}

/// The calls to a shard, which these tests don't make.
macro_rules! refuse {
    ($($method:ident)*) => {
        $(async fn $method(&self, _: Request<Bytes>) -> Result<Response<Bytes>, Status> {
            Err(Status::unimplemented("a call to a shard"))
        })*
    };
}

impl OxiaCoordination for Coordination {
    async fn push_shard_assignments(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<Bytes>, Status> {
        let peer = request.remote_addr();
        let pushed = push_shard_assignments(&self.slot_ctx, request.into_inner(), peer);
        pushed.await.map(Response::new)
    }

    async fn handshake(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        let bound = handshake(&self.slot_ctx, request.get_ref(), request.remote_addr());
        bound.await.map(Response::new)
    }

    async fn get_info(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        get_info(request.get_ref(), request.remote_addr()).map(Response::new)
    }

    refuse! {
        new_term become_leader add_follower get_status delete_shard remove_observer freeze_shard
    }
}

/// The assignments of the namespace `default`, whose only shard, 1, `leader`
/// leads.
pub(super) fn leading(leader: &str) -> ShardAssignments {
    assignments(&[("default", &[(1, leader)])])
}

/// The assignments of `namespaces`, each with the leaders of its shards.
pub(super) fn assignments(namespaces: &[(&str, &[(i64, &str)])]) -> ShardAssignments {
    let namespaces = namespaces.iter().map(|&(name, shards)| {
        let assignments = shards.iter().map(|&(shard, leader)| ShardAssignment {
            shard,
            leader: leader.as_bytes().to_vec(),
            ..Default::default()
        });
        let namespace = NamespaceShardsAssignment {
            assignments: assignments.collect(),
            ..Default::default()
        };
        (name.to_owned(), namespace)
    });
    ShardAssignments {
        namespaces: namespaces.collect(),
        ..Default::default()
    }
}
