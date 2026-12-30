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
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use buffa::Message;
use bytes::Bytes;
use grpc_compio::BoxError;
use grpc_compio::server::{
    Call, HandlerPanics, Listener, ListenerOptions, Router, Server, ServerBridge, Service,
    SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle,
};
use http::{HeaderMap, HeaderName, HeaderValue};
use oxia_async::{CancellationToken, watch};
use oxia_auth::{
    AuthError, Authenticated, AuthenticationProvider, GrpcAuthenticationDelegator,
    METADATA_AUTHORIZATION_KEY,
};
use oxia_ds_config::{Config, InitialShards};
use oxia_ds_shard::tests::{NAMESPACE, TempDir};
use oxia_ds_shard::{LeaderCount, ShardDirector};
use oxia_error::{Code, Status};
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use oxia_proto::replication::HandshakeRequest;
use oxia_proto::services::compat::oxia_client_server as compat;
use oxia_proto::services::replication::oxia_coordination_server::OxiaCoordinationServer;
use oxia_proto::services::replication::oxia_log_replication_server::OxiaLogReplicationServer;
use oxia_proto::services::v1::oxia_client_server as v1;
use oxia_rpc::client::{Client, build_endpoint};
use tokio::sync::oneshot;

use super::fixtures::{
    self, HeldCtl, INSTANCE, TestCtl, TestData, delete_shard, instance_id_of, new_data_slot,
    new_manifest,
};
use crate::admission::{AuthorityControl, InstanceControl};
use crate::ctl::FindOrAssign;
use crate::data::handler::{ClientService, CoordinationService, ReplicationService};
use crate::initial::{CalledAuthority, NoteAuthority};
use crate::route::{ShardPlacement, find_internal_route, find_method, find_route};
use crate::{CtlSlots, Lead, ToCtl};

pub(crate) const GET_SHARD_ASSIGNMENTS: &str = "/io.oxia.proto.v1.OxiaClient/GetShardAssignments";
pub(crate) const WRITE: &str = "/io.oxia.proto.v1.OxiaClient/Write";
pub(crate) const CREATE_SESSION: &str = "/io.oxia.proto.v1.OxiaClient/CreateSession";
pub(crate) const WRITE_STREAM: &str = "/io.oxia.proto.v1.OxiaClient/WriteStream";
pub(crate) const HANDSHAKE: &str = "/replication.OxiaCoordination/Handshake";
pub(crate) const GET_INFO: &str = "/replication.OxiaCoordination/GetInfo";
pub(crate) const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
pub(crate) const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
pub(crate) const DELETE_SHARD: &str = "/replication.OxiaCoordination/DeleteShard";
pub(crate) const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
pub(crate) const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";
pub(crate) const REMOVE_OBSERVER: &str = "/replication.OxiaCoordination/RemoveObserver";
pub(crate) const FREEZE_SHARD: &str = "/replication.OxiaCoordination/FreezeShard";
pub(crate) const PUSH: &str = "/replication.OxiaCoordination/PushShardAssignments";
pub(crate) const TRUNCATE: &str = "/replication.OxiaLogReplication/Truncate";
pub(crate) const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";
pub(crate) const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
pub(crate) const HEALTH_CHECK: &str = "/grpc.health.v1.Health/Check";

/// The header with the instance that the server is bound to.
pub(crate) const ID: (&str, &str) = ("instance-id", INSTANCE);

/// The header with the token that the ports take, if they check it.
pub(crate) const TOKEN: (&str, &str) = (METADATA_AUTHORIZATION_KEY, "a-token");

/// The authority that the calls name.
pub(crate) const AUTHORITY: &str = "a:1";

/// What the server starts with.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Start {
    /// No handshake has bound it yet, and it checks the authorities.
    Unbound,
    /// It is bound to the instance of [`ID`], and checks no authority.
    Bound,
    /// As [`Bound`](Self::Bound), and it checks that the token of each call is [`TOKEN`].
    Checking,
    /// As [`Bound`](Self::Bound), with the services of the two ports, which
    /// answer in place of [`Whereabouts`].
    Serving,
    /// As [`Serving`](Self::Serving), but with initial shards: it has no instance.
    InitialShards,
}

impl Start {
    /// Whether the ports have their services.
    fn has_services(self) -> bool {
        matches!(self, Start::Serving | Start::InitialShards)
    }

    /// What its ctl slot starts with.
    fn of_ctl_slot(self) -> fixtures::Start {
        match self {
            Start::Unbound => fixtures::Start::Unbound,
            Start::Bound | Start::Checking | Start::Serving => fixtures::Start::Bound,
            Start::InitialShards => fixtures::Start::InitialShards,
        }
    }
}

/// Where a call goes.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Port {
    Public,
    Internal,
}

/// A server of two data slots, each of which listens on ports of its own, so
/// that a test chooses the slot that accepts its call.
pub(crate) struct TestServer {
    /// The context of the server, which its close cancels before it stops the slots.
    pub(crate) ctx: CancellationToken,
    data: SlotsHandle<TestData>,
    ctl: Option<SlotHandle<TestCtl>>,
    /// The public and the internal port of each slot.
    ports: [[u16; 2]; 2],
    /// How many tokens the ports have checked.
    checks: Arc<AtomicUsize>,
    files: TempDir,
}

impl TestServer {
    async fn start(start: Start) -> Self {
        let ports = Arc::new(Mutex::new([[0; 2]; 2]));
        let mail = SlotBridge::<TestCtl, TestData>::new();
        let calls = ServerBridge::new();
        let health = ServerBridge::new();
        let (to_ctl, health_to_ctl) = (calls.clone(), health.clone());
        let (assignments, latest) = watch();
        let files = TempDir::new("routes");
        let dir = files.0.clone();
        let (public, internal) = (Arc::clone(&ports), Arc::clone(&ports));
        let validate = matches!(start, Start::Unbound);
        let checks = Arc::new(AtomicUsize::new(0));
        let checked = matches!(start, Start::Checking).then(|| Arc::clone(&checks));
        let checked_too = checked.clone();
        let manifest = new_manifest(start.of_ctl_slot(), &files.0).await.unwrap();
        let instance_id = instance_id_of(manifest.as_ref());
        let ctx = CancellationToken::new();
        let of_data = ctx.clone();
        let data = Slots::new("data", 2)
            .mailbox(move |_: SlotContext| {
                let instance_id = Arc::clone(&instance_id);
                let leaders = LeaderCount::default();
                new_data_slot(of_data.clone(), &dir, latest.clone(), instance_id, leaders)
            })
            .bridge(&mail)
            .add_server(move |slot_ctx: SlotContext<TestData>| {
                let (ports, health) = (Arc::clone(&public), health_to_ctl.clone());
                let checks = checked.clone();
                async move {
                    let check = AuthorityControl {
                        assignments: Rc::clone(&slot_ctx.local().assignments),
                        validate,
                    };
                    let mut router =
                        serve(&slot_ctx, Port::Public, &health, &ports, checks).await?;
                    if start.has_services() {
                        router = add_public_services(router, &slot_ctx);
                    }
                    router = router.interceptor(check);
                    if matches!(start, Start::InitialShards) {
                        router = router.interceptor(NoteAuthority);
                    }
                    Ok::<_, BoxError>(router)
                }
            })
            .add_server(move |slot_ctx: SlotContext<TestData>| {
                let (ports, calls) = (Arc::clone(&internal), to_ctl.clone());
                let checks = checked_too.clone();
                async move {
                    let mut router =
                        serve(&slot_ctx, Port::Internal, &calls, &ports, checks).await?;
                    if start.has_services() {
                        router = add_internal_services(router, &slot_ctx);
                    }
                    Ok::<_, BoxError>(router.interceptor(InstanceControl(slot_ctx)))
                }
            })
            .serve();
        let ctl = CtlSlots::new(
            ctx.clone(),
            Config::default().into(),
            Arc::new(<[LeaderCount; 2]>::default()),
            assignments,
            &mail,
            health,
            manifest.map(|manifest| (manifest, calls)),
        );
        let ctl = ctl.bootstrap();
        data.ready().await.unwrap();
        ctl.ready().await.unwrap();
        let ports = *ports.lock().unwrap();
        TestServer {
            ctx,
            data,
            ctl: Some(ctl),
            ports,
            checks,
            files,
        }
    }

    /// A client of `port` on the data slot `slot`, whose calls name
    /// `authority`.
    pub(crate) fn client(&self, slot: usize, port: Port, authority: &str) -> Client {
        let target = format!("127.0.0.1:{}", self.ports[slot][port as usize]);
        let endpoint = build_endpoint(&target, None).unwrap();
        let endpoint = endpoint.origin(authority.parse().unwrap());
        Client::new(endpoint.connect_lazy())
    }

    /// How many tokens the ports have checked since the last time.
    pub(crate) fn take_checks(&self) -> usize {
        self.checks.swap(0, Ordering::Relaxed)
    }

    /// The answer to a call of the internal port that the data slot `slot`
    /// accepts, or the code of its error.
    pub(crate) async fn call(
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
    pub(crate) async fn open(&self, slot: usize, shard: u8) -> Result<String, Code> {
        self.call(slot, NEW_TERM, &[ID], &[0x10, shard]).await
    }

    /// Asks for `shard`, which opens nothing, with a call that the data slot
    /// `slot` accepts.
    pub(crate) async fn status(&self, slot: usize, shard: u8) -> Result<String, Code> {
        self.call(slot, GET_STATUS, &[ID], &[0x08, shard]).await
    }

    /// Gives the data slots assignments that allow `authority`, which they may not have read yet, once
    /// it has bound the server.
    pub(crate) async fn allow(&self, authority: &str) {
        self.bind().await;
        let assignments = ShardAssignments {
            allowed_authorities: vec![authority.into()],
            ..Default::default()
        };
        let pushed = self
            .call(0, PUSH, &[ID], &assignments.encode_to_vec())
            .await;
        pushed.unwrap();
    }

    /// Binds the server to the instance of [`ID`].
    pub(crate) async fn bind(&self) {
        let handshake = HandshakeRequest {
            instance_id: INSTANCE.into(),
            ..Default::default()
        };
        let shook = self
            .call(0, HANDSHAKE, &[], &handshake.encode_to_vec())
            .await;
        shook.unwrap();
    }

    /// The files of the log and the database of `shard`.
    pub(crate) fn files_of(&self, shard: i64) -> Vec<String> {
        let of_shard = format!("shard-{shard}/");
        let mut found = Vec::new();
        let mut dirs = vec![self.files.0.clone()];
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                let name = path.display().to_string();
                if path.is_dir() {
                    dirs.push(path);
                } else if name.contains(&of_shard) {
                    found.push(name);
                }
            }
        }
        found
    }

    /// Has the next write of the `MANIFEST` fail: a file is in the place of its directory.
    pub(crate) fn break_manifest(&self) {
        let dir = self.files.0.join("db");
        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::write(dir, b"").unwrap();
    }

    /// Has the data slots lead `shards`, the initial ones, whose assignments they may not have read
    /// yet.
    pub(crate) async fn lead(&self, shards: InitialShards) {
        let (reply, led) = oneshot::channel();
        let ctl = self.ctl.as_ref().unwrap().mailbox();
        ctl.mail(ToCtl::Lead(Lead { shards, reply })).await.unwrap();
        led.await.unwrap().unwrap();
    }

    /// Has the ctl slot assign `shard` to a slot, which doesn't hear of it.
    pub(crate) async fn assign(&self, shard: i64) {
        let (reply, found) = oneshot::channel();
        let find = ToCtl::FindOrAssign(FindOrAssign {
            shard,
            may_assign: true,
            reply,
        });
        let ctl = self.ctl.as_ref().unwrap().mailbox();
        ctl.mail(find).await.unwrap();
        found.await.unwrap();
    }

    /// Stops the ctl slot in the middle of a message, and fills its mailbox: the
    /// next one that a data slot sends waits until the [`HeldCtl`] is dropped.
    pub(crate) async fn hold_ctl_slot(&self) -> HeldCtl {
        let held = HeldCtl::new(self.ctl.as_ref().unwrap().mailbox()).await;
        held.fill();
        held
    }

    pub(crate) async fn stop_ctl_slot(&mut self) {
        let ctl = self.ctl.take().unwrap();
        ctl.shutdown();
        ctl.await.unwrap();
    }
}

/// Runs `test` on a server.
pub(crate) async fn with_server(start: Start, test: impl AsyncFnOnce(&mut TestServer)) {
    let mut server = TestServer::start(start).await;
    test(&mut server).await;
    server.data.shutdown();
    server.data.await.unwrap();
    if let Some(ctl) = server.ctl {
        ctl.shutdown();
        ctl.await.unwrap();
    }
}

pub(crate) async fn invoke(
    client: &Client,
    path: &str,
    fields: &[(&'static str, &str)],
    message: &[u8],
) -> Result<String, Status> {
    let message = Bytes::copy_from_slice(message);
    let answered = client.invoke(path, message, headers(fields), None).await?;
    Ok(String::from_utf8_lossy(&answered).into_owned())
}

pub(crate) fn headers(fields: &[(&'static str, &str)]) -> HeaderMap {
    let fields = fields.iter().map(|&(name, value)| {
        let value = HeaderValue::from_bytes(value.as_bytes()).unwrap();
        (HeaderName::from_static(name), value)
    });
    fields.collect()
}

/// Adds the services of the public port to `router`, as the server does.
fn add_public_services(router: Router, slot_ctx: &SlotContext<TestData>) -> Router {
    router
        .add_service(v1::OxiaClientServer::new(ClientService::new(slot_ctx)))
        .add_service(compat::OxiaClientServer::new(ClientService::new(slot_ctx)))
}

/// The same, for the internal port.
fn add_internal_services(router: Router, slot_ctx: &SlotContext<TestData>) -> Router {
    let coordination = CoordinationService::new(slot_ctx.clone());
    router
        .add_service(OxiaCoordinationServer::new(coordination).shielded())
        .add_service(OxiaLogReplicationServer::new(ReplicationService::new(
            slot_ctx,
        )))
}

/// The server of `port` on a data slot, whose number it adds to `ports`, with the bridge `calls` to
/// the ctl slot, which counts the tokens that it checks in `checks`, if it does. It isn't made of a
/// `GrpcServer`, which has one port for all the slots.
async fn serve(
    slot_ctx: &SlotContext<TestData>,
    port: Port,
    calls: &ServerBridge,
    ports: &Mutex<[[u16; 2]; 2]>,
    checks: Option<Arc<AtomicUsize>>,
) -> Result<Router, BoxError> {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let listener = Listener::bind(address, ListenerOptions::new()).await?;
    ports.lock().unwrap()[slot_ctx.id().index()][port as usize] = listener.local_addr()?.port();
    let mut server = Server::builder()
        .handler_panics(HandlerPanics::Propagate)
        .listener(listener);
    if let Some(checks) = checks {
        let provider = Rc::new(CountingProvider(checks));
        server = server.authenticate(GrpcAuthenticationDelegator::new(provider));
    }
    let placement = ShardPlacement::new(slot_ctx.clone());
    let server = match port {
        Port::Public => server.route_by(placement, find_route),
        Port::Internal => server.route_by(placement, find_internal_route),
    };
    Ok(server.bridge(calls).fallback(Whereabouts(slot_ctx.clone())))
}

/// Takes [`TOKEN`] alone, and counts the tokens that it checks.
struct CountingProvider(Arc<AtomicUsize>);

impl AuthenticationProvider for CountingProvider {
    fn authenticate<'a>(&'a self, token: &'a str) -> Authenticated<'a> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            let is_valid = token == TOKEN.1;
            let refused = || AuthError::Unauthenticated("refused".to_owned());
            is_valid.then(|| "user".to_owned()).ok_or_else(refused)
        })
    }
}

/// Answers each call with its slot, the shards that the slot runs, and the authority that it was sent
/// to, if an interceptor noted it. As the handlers do, it makes the shard of a call that may make one, if the
/// slot is assigned it, and of no other call.
struct Whereabouts(SlotContext<TestData>);

impl Service for Whereabouts {
    async fn call(&self, mut call: Call) -> Status {
        let answered = async {
            let message = call.requests.single().await?;
            let director = &self.0.local().director;
            let path = call.path();
            let method = find_method(path);
            let shard = method.and_then(|method| method.find_shard(call.headers(), &message));
            match (path, shard) {
                (DELETE_SHARD, Some(shard)) => delete_shard(&self.0, shard, -1).await,
                (NEW_TERM | BECOME_LEADER | TRUNCATE | REPLICATE | SEND_SNAPSHOT, Some(shard)) => {
                    let _ = director.get_or_create(shard, NAMESPACE);
                }
                _ => {}
            }
            let shards = (0..10).filter(|&shard| director.get(shard).is_ok());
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
