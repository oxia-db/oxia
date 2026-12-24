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

use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::task::{Context, Wake, Waker};

use bytes::Bytes;
use grpc_compio::BoxError;
use grpc_compio::server::{
    Call, Listener, ListenerOptions, Router, Service, Slot, SlotBridge, SlotContext, SlotHandle,
    Slots, SlotsHandle,
};
use http::{HeaderMap, HeaderName, HeaderValue};
use oxia_dsapi::assignment::Assignments;
use oxia_dsapi::messages::{Found, ToCtl};
use oxia_dsapi::method::find_method;
use oxia_dsapi::server::build_server;
use oxia_dscp::manifest::Manifest;
use oxia_dscp::slots::{CtlMessage, CtlSlot, Data};
use oxia_dsdp::controller::shard_director::tests::{Env, NAMESPACE};
use oxia_dsdp::rpc::rpc_provider::ReplicationRpcProvider;
use oxia_error::{Code, Status};
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use oxia_proto::services::replication::oxia_coordination_server::OxiaCoordinationServer;
use oxia_proto::services::replication::oxia_log_replication_server::OxiaLogReplicationServer;
use oxia_proto::services::v1::oxia_client_server::OxiaClientServer;
use oxia_rpc::client::{Client, build_endpoint};
use oxia_rt::Runtime;
use roble::sim::SimFs;
use tokio::sync::oneshot;

use crate::service::checks::CalledAuthority;
use crate::service::{
    AuthorityCheck, ClientService, CoordinationService, InstanceCheck, Placed, ReplicationService,
    route_call,
};

type Ctl = CtlSlot<SimFs, ReplicationRpcProvider>;

type TestData = Data<SimFs, ReplicationRpcProvider>;

pub(super) const GET_SHARD_ASSIGNMENTS: &str = "/io.oxia.proto.v1.OxiaClient/GetShardAssignments";
pub(super) const WRITE: &str = "/io.oxia.proto.v1.OxiaClient/Write";
pub(super) const CREATE_SESSION: &str = "/io.oxia.proto.v1.OxiaClient/CreateSession";
pub(super) const WRITE_STREAM: &str = "/io.oxia.proto.v1.OxiaClient/WriteStream";
pub(super) const HANDSHAKE: &str = "/replication.OxiaCoordination/Handshake";
pub(super) const GET_INFO: &str = "/replication.OxiaCoordination/GetInfo";
pub(super) const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
pub(super) const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
pub(super) const DELETE_SHARD: &str = "/replication.OxiaCoordination/DeleteShard";
pub(super) const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
pub(super) const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";
pub(super) const REMOVE_OBSERVER: &str = "/replication.OxiaCoordination/RemoveObserver";
pub(super) const FREEZE_SHARD: &str = "/replication.OxiaCoordination/FreezeShard";
pub(super) const PUSH: &str = "/replication.OxiaCoordination/PushShardAssignments";
pub(super) const TRUNCATE: &str = "/replication.OxiaLogReplication/Truncate";
pub(super) const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";
pub(super) const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
pub(super) const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";

const INSTANCE: &str = "cluster-a";

/// The header with the instance that the server is bound to.
pub(super) const ID: (&str, &str) = ("instance-id", INSTANCE);

/// The authority that the calls name.
pub(super) const AUTHORITY: &str = "a:1";

/// What the server starts with.
#[derive(Debug, Clone, Copy)]
pub(super) enum Start {
    /// No handshake has bound it yet, and it checks the authorities.
    Unbound,
    /// It is bound to the instance of [`ID`], and checks no authority.
    Bound,
    /// As [`Bound`](Self::Bound), with the services of the two ports, which
    /// answer in place of [`Whereabouts`].
    Serving,
}

/// Where a call goes.
#[derive(Debug, Clone, Copy)]
pub(super) enum Port {
    Public,
    Internal,
}

/// A server of two data slots, each of which listens on ports of its own, so
/// that a test chooses the slot that accepts its call.
pub(super) struct TestServer {
    data: SlotsHandle<TestData>,
    ctl: Option<SlotHandle<Ctl>>,
    /// The public and the internal port of each slot.
    ports: [[u16; 2]; 2],
}

impl TestServer {
    async fn start(start: Start) -> Self {
        let ports = Arc::new(Mutex::new([[0; 2]; 2]));
        let mail = SlotBridge::<Ctl, TestData>::new();
        let (public, internal) = (Arc::clone(&ports), Arc::clone(&ports));
        let validate = matches!(start, Start::Unbound);
        let data = Slots::new("data", 2)
            .mailbox(|_: SlotContext| {
                let director = Env::new(Runtime::compio()).director;
                TestData::new(director, Rc::default(), Rc::default())
            })
            .bridge(&mail)
            .add_server(move |slot_ctx: SlotContext<TestData>| {
                let ports = Arc::clone(&public);
                async move {
                    let check = AuthorityCheck {
                        assignments: Rc::clone(slot_ctx.local().assignments()),
                        validate,
                    };
                    let mut router = serve(&slot_ctx, Port::Public, &ports).await?;
                    if matches!(start, Start::Serving) {
                        let service = ClientService::new(slot_ctx.clone());
                        router = router.add_service(OxiaClientServer::new(service));
                    }
                    Ok::<_, BoxError>(router.layer(check))
                }
            })
            .add_server(move |slot_ctx: SlotContext<TestData>| {
                let ports = Arc::clone(&internal);
                async move {
                    let mut router = serve(&slot_ctx, Port::Internal, &ports).await?;
                    if matches!(start, Start::Serving) {
                        let coordination = CoordinationService::new(slot_ctx.clone());
                        let replication = ReplicationService::new(slot_ctx.clone());
                        router = router
                            .add_service(OxiaCoordinationServer::new(coordination))
                            .add_service(OxiaLogReplicationServer::new(replication));
                    }
                    Ok::<_, BoxError>(router.layer(InstanceCheck { slot_ctx }))
                }
            })
            .serve();
        let ctl = Slot::new("ctl")
            .mailbox(move |_: SlotContext| async move {
                let manifest = Manifest::open(SimFs::new(), Path::new("db")).await?;
                if !matches!(start, Start::Unbound) {
                    manifest.set_instance_id(INSTANCE).await?;
                }
                Ok::<_, BoxError>(Ctl::new(2, Some(manifest)))
            })
            .bridge(&mail)
            .serve();
        data.ready().await.unwrap();
        ctl.ready().await.unwrap();
        let ports = *ports.lock().unwrap();
        TestServer {
            data,
            ctl: Some(ctl),
            ports,
        }
    }

    /// A client of `port` on the data slot `slot`, whose calls name
    /// `authority`.
    pub(super) fn client(&self, slot: usize, port: Port, authority: &str) -> Client {
        let target = format!("127.0.0.1:{}", self.ports[slot][port as usize]);
        let endpoint = build_endpoint(&target, None).unwrap();
        let endpoint = endpoint.origin(authority.parse().unwrap());
        Client::new(endpoint.connect_lazy())
    }

    /// The answer to a call of the internal port that the data slot `slot`
    /// accepts, or the code of its error.
    pub(super) async fn call(
        &self,
        slot: usize,
        path: &str,
        fields: &[(&'static str, &str)],
        message: &[u8],
    ) -> Result<String, Code> {
        let client = self.client(slot, Port::Internal, AUTHORITY);
        let answered = invoke(&client, path, fields, message).await;
        answered.map_err(|status| status.code())
    }

    /// Opens `shard` with a call that the data slot `slot` accepts.
    pub(super) async fn open(&self, slot: usize, shard: u8) -> Result<String, Code> {
        self.call(slot, NEW_TERM, &[ID], &[0x10, shard]).await
    }

    /// Asks for `shard`, which opens nothing, with a call that the data slot
    /// `slot` accepts.
    pub(super) async fn status(&self, slot: usize, shard: u8) -> Result<String, Code> {
        self.call(slot, GET_STATUS, &[ID], &[0x08, shard]).await
    }

    /// Gives the data slots assignments that allow `authority`.
    pub(super) async fn allow(&self, authority: &str) {
        let message = ShardAssignments {
            allowed_authorities: vec![authority.into()],
            ..Default::default()
        };
        self.assign(message.into()).await;
    }

    /// Gives the data slots `assignments`, which they may not have read yet.
    pub(super) async fn assign(&self, assignments: Assignments) {
        let assignments = Box::new(assignments);
        let (reply, assigned) = oneshot::channel();
        let ctl = self.ctl.as_ref().unwrap().mailbox();
        let message = CtlMessage::Assign { assignments, reply };
        ctl.mail(message).await.unwrap();
        assigned.await.unwrap().unwrap();
    }

    /// Stops the ctl slot in the middle of a message, and fills its mailbox: the
    /// next one that a data slot sends waits until the [`HeldCtl`] is dropped.
    pub(super) async fn hold_ctl_slot(&self) -> HeldCtl {
        let ctl = self.ctl.as_ref().unwrap().mailbox();
        let find = |reply| {
            CtlMessage::Data(ToCtl::Find {
                shard: 0,
                may_open: false,
                instance_id: None,
                reply,
            })
        };
        let (reached, held) = channel();
        let (release, released) = channel();
        let gate = Waker::from(Arc::new(Gate {
            reached: Mutex::new(reached),
            released: Mutex::new(released),
        }));
        let (reply, mut answer) = oneshot::channel();
        let waiting = Pin::new(&mut answer).poll(&mut Context::from_waker(&gate));
        assert!(waiting.is_pending());
        ctl.mail(find(reply)).await.unwrap();
        held.recv().unwrap();
        while ctl.try_mail(find(oneshot::channel().0)).is_ok() {}
        HeldCtl {
            _answer: answer,
            _release: release,
        }
    }

    pub(super) async fn stop_ctl_slot(&mut self) {
        let ctl = self.ctl.take().unwrap();
        ctl.shutdown();
        ctl.await.unwrap();
    }
}

/// A ctl slot that is stopped until this is dropped.
pub(super) struct HeldCtl {
    /// Whose waker holds the ctl slot.
    _answer: oneshot::Receiver<Found>,
    _release: Sender<()>,
}

/// A waker that holds the thread that wakes it.
struct Gate {
    reached: Mutex<Sender<()>>,
    released: Mutex<Receiver<()>>,
}

impl Wake for Gate {
    fn wake(self: Arc<Self>) {
        let _ = self.reached.lock().unwrap().send(());
        // Fails once the other end is dropped
        let _ = self.released.lock().unwrap().recv();
    }
}

/// Runs `test` on a server.
pub(super) fn with_server(start: Start, test: impl AsyncFnOnce(&mut TestServer)) {
    Runtime::block_on_compio(|_| async {
        let mut server = TestServer::start(start).await;
        test(&mut server).await;
        server.data.shutdown();
        server.data.await.unwrap();
        if let Some(ctl) = server.ctl {
            ctl.shutdown();
            ctl.await.unwrap();
        }
    })
    .unwrap();
}

pub(super) async fn invoke(
    client: &Client,
    path: &str,
    fields: &[(&'static str, &str)],
    message: &[u8],
) -> Result<String, Status> {
    let message = Bytes::copy_from_slice(message);
    let answered = client.invoke(path, message, headers(fields), None).await?;
    Ok(String::from_utf8(answered.into()).unwrap())
}

pub(super) fn headers(fields: &[(&'static str, &str)]) -> HeaderMap {
    let fields = fields.iter().map(|&(name, value)| {
        let value = HeaderValue::from_bytes(value.as_bytes()).unwrap();
        (HeaderName::from_static(name), value)
    });
    fields.collect()
}

/// The server of `port` on a data slot, whose number it adds to `ports`.
async fn serve(
    slot_ctx: &SlotContext<TestData>,
    port: Port,
    ports: &Mutex<[[u16; 2]; 2]>,
) -> Result<Router, BoxError> {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let listener = Listener::bind(address, ListenerOptions::new()).await?;
    let number = listener.local_addr()?.port();
    ports.lock().unwrap()[slot_ctx.id().index()][port as usize] = number;
    Ok(build_server(&Runtime::compio(), None, None)
        .listener(listener)
        .route_by(Placed(slot_ctx.clone()), route_call)
        .fallback(Whereabouts(slot_ctx.clone())))
}

/// Answers each call with its slot, the shards that the slot runs, and the
/// authority that the check of the public port found.
struct Whereabouts(SlotContext<TestData>);

impl Service for Whereabouts {
    async fn call(&self, mut call: Call) -> Status {
        let answered = async {
            let message = call.requests.single().await?;
            let director = self.0.local().director();
            if call.path() == DELETE_SHARD {
                let method = find_method(DELETE_SHARD).unwrap();
                let shard = method.find_shard(call.headers(), &message).unwrap();
                let controller = director.get(shard).unwrap();
                controller.delete_shard(NAMESPACE, -1).await.unwrap();
                TestData::release_shard(&self.0, shard).await;
            }
            let shards = (0..10).filter(|&shard| director.get(shard).is_some());
            let shards: Vec<_> = shards.collect();
            let mut answer = format!("slot {} runs {shards:?}", self.0.id().index());
            if let Some(called) = call.extensions_mut().get::<CalledAuthority>() {
                answer += &format!(" for {:?}", called.0);
            }
            call.responses.send_message(answer.into()).await
        };
        answered.await.err().unwrap_or_else(|| Status::ok(""))
    }
}
