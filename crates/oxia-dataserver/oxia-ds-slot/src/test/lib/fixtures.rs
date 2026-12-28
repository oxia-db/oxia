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

//! The data slots and the ctl slot of the tests, on the simulated filesystem, what holds the ctl
//! slot in the middle of a message, and the assignments that the tests give.

use std::cell::Cell;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::pin::Pin;
use std::process::Command;
use std::rc::Rc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Wake, Waker};

use buffa::view::OwnedView;
use bytes::Bytes;
use grpc_compio::client::{Endpoint, Grpc, SlotAwareChannel};
use grpc_compio::routing::{Placement, Route, RouteKey, RouteRequest, SlotId};
use grpc_compio::server::{
    MailboxRef, Router, Routes, Server, Slot, SlotBridge, SlotContext, SlotHandle, Slots,
};
use grpc_compio::{BoxError, Request, Response};
use oxia_async::{CancellationToken, Publisher, Watch, watch};
use oxia_ds_config::{Config, InitialShards};
use oxia_ds_shard::replication::{GrpcReplicationProvider, ReplicationProviderFactory};
use oxia_ds_shard::tests::{NAMESPACE, TempDir};
use oxia_ds_shard::{Director, LeaderCount};
use oxia_proto::io::oxia::proto::v1::{
    NamespaceShardsAssignment, ShardAssignment, ShardAssignments,
};
use oxia_proto::replication::{DeleteShardRequest, KeySortingType};
use oxia_proto::services::BytesCodec;
use oxia_proto::services::replication::oxia_coordination_server::OxiaCoordination;
use oxia_rpc::headers::METADATA_INSTANCE_ID;
use roble::FileFs;
use tokio::sync::{Barrier, oneshot};

use super::server::{GET_STATUS, NEW_TERM};
use crate::assignments::Assignments;
use crate::ctl::manifest::Manifest;
use crate::ctl::{CTL_SLOT, FindOrAssign};
use crate::data::handler::CoordinationService;
use crate::error::SlotError;
use crate::route::ShardPlacement;
use crate::{CtlSlot, DataSlot, DataSlotConfig, SharedState, ToCtl};

/// The instance that the servers are bound to.
pub(crate) const INSTANCE: &str = "cluster-a";

pub(crate) type TestData = DataSlot<Director<FileFs, GrpcReplicationProvider>>;

pub(crate) type TestCtl = CtlSlot<Director<FileFs, GrpcReplicationProvider>>;

/// A data slot, made on its own thread, which watches the `assignments`, and counts its
/// shards that lead in `leaders`. The server, whose context is `ctx`, is bound to `instance_id`. Its
/// files are in `dir`.
pub(crate) fn new_data_slot(
    ctx: CancellationToken,
    dir: &Path,
    assignments: Watch<Arc<Assignments>>,
    instance_id: Arc<OnceLock<String>>,
    leaders: LeaderCount,
) -> TestData {
    let mut config = Config::default();
    config.storage.wal.dir = dir.join("wal");
    config.storage.database.dir = dir.join("db");
    config.fill_defaults();
    let replication_provider_factory = ReplicationProviderFactory::default();
    let slot_config = DataSlotConfig::new(config, FileFs, replication_provider_factory);
    let (shared, _) = SharedState::new(&slot_config, instance_id);
    let shared = SharedState {
        assignments,
        ..shared
    };
    DataSlot::new(ctx, &slot_config, &shared, leaders)
}

/// The initial shards of a server.
pub(crate) const SHARDS: InitialShards = InitialShards {
    count: 3,
    key_sorting: KeySortingType::NATURAL,
    notifications_enabled: true,
};

/// What a ctl slot starts with.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Start {
    /// The server has initial shards, and so no `MANIFEST`.
    InitialShards,
    /// No handshake has bound the server yet.
    Unbound,
    /// The `MANIFEST` has [`INSTANCE`] as the server starts.
    Bound,
}

/// The ctl slot of two data slots, which count their `leaders`, and watch the `assignments`.
pub(crate) fn new_ctl_slot(
    manifest: Option<Manifest<FileFs>>,
    leaders: [LeaderCount; 2],
    assignments: Publisher<Arc<Assignments>>,
) -> TestCtl {
    TestCtl::new(
        CancellationToken::new(),
        &Config::default().into(),
        Arc::new(leaders),
        manifest,
        assignments,
    )
}

/// The `MANIFEST` that a ctl slot starts with, in `dir`, if it has one.
pub(crate) async fn new_manifest(
    start: Start,
    dir: &Path,
) -> Result<Option<Manifest<FileFs>>, SlotError> {
    if matches!(start, Start::InitialShards) {
        return Ok(None);
    }
    let dir = dir.join("db");
    let mut manifest = Manifest::open(FileFs, &dir).await?;
    if matches!(start, Start::Bound) {
        manifest.set_instance_id(INSTANCE).await?;
        manifest = Manifest::open(FileFs, &dir).await?;
    }
    Ok(Some(manifest))
}

/// The value that has the instance of the server of `manifest`, if it has one.
pub(crate) fn instance_id_of(manifest: Option<&Manifest<FileFs>>) -> Arc<OnceLock<String>> {
    manifest
        .map(Manifest::shared_instance_id)
        .unwrap_or_default()
}

/// Runs `check` on two data slots at once, with a barrier for their steps, and
/// then `after`, once they have stopped, with the ctl slot, which it [stops](stop).
pub(crate) async fn on_data_slots(
    start: Start,
    check: impl AsyncFn(&SlotContext<TestData>, &Barrier) + Send + Sync + 'static,
    after: impl AsyncFnOnce(SlotHandle<TestCtl>),
) {
    let check = Arc::new(check);
    let steps = Arc::new(Barrier::new(2));
    let files = TempDir::new("data-slots");
    let dir = files.0.clone();
    let manifest = new_manifest(start, &dir).await.unwrap();
    let instance_id = instance_id_of(manifest.as_ref());
    let bridge = SlotBridge::<TestCtl, TestData>::new();
    let (assignments, latest) = watch();
    let leaders = <[LeaderCount; 2]>::default();
    let counted = leaders.clone();
    let data = Slots::new("data", 2)
        .mailbox(move |slot_ctx: SlotContext| {
            let leaders = counted[slot_ctx.id().index()].clone();
            new_data_slot(
                CancellationToken::new(),
                &dir,
                latest.clone(),
                Arc::clone(&instance_id),
                leaders,
            )
        })
        .bridge(&bridge)
        .add_server(move |slot_ctx: SlotContext<TestData>| {
            let (check, steps) = (Arc::clone(&check), Arc::clone(&steps));
            async move {
                check(&slot_ctx, &steps).await;
                no_routes()
            }
        })
        .serve();
    let ctl = Slot::new("ctl")
        .mailbox(move |_: SlotContext| new_ctl_slot(manifest, leaders, assignments))
        .bridge(&bridge)
        .serve();
    data.ready().await.unwrap();
    data.shutdown();
    data.await.unwrap();
    after(ctl).await;
}

/// Stops the ctl slot.
pub(crate) async fn stop(ctl: SlotHandle<TestCtl>) {
    ctl.shutdown();
    ctl.await.unwrap();
}

/// A server that a slot needs to run a check before it is ready.
pub(crate) fn no_routes() -> Result<Router, BoxError> {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let mut server = Server::builder().listen(address);
    Ok(server.add_routes(Routes::default()))
}

/// A ctl slot that is stopped in the middle of a message, until this is dropped.
pub(crate) struct HeldCtl {
    ctl: MailboxRef<ToCtl>,
    /// Whose waker holds the thread of the ctl slot.
    _answer: oneshot::Receiver<Option<SlotId>>,
    release: Sender<()>,
}

impl HeldCtl {
    /// Holds the ctl slot of the mailbox `ctl`, once it has handled the messages before.
    pub(crate) async fn new(ctl: MailboxRef<ToCtl>) -> Self {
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
        HeldCtl {
            ctl,
            _answer: answer,
            release,
        }
    }

    /// Fills the mailbox: the next message that a data slot sends waits until the ctl slot goes
    /// on.
    pub(crate) fn fill(&self) {
        while self.ctl.try_mail(find(oneshot::channel().0)).is_ok() {}
    }

    /// Has the ctl slot panic, which loses the messages of its mailbox.
    pub(crate) fn fail(self) {
        self.release.send(()).unwrap();
    }
}

/// A question that changes nothing.
fn find(reply: oneshot::Sender<Option<SlotId>>) -> ToCtl {
    ToCtl::FindOrAssign(FindOrAssign {
        shard: 0,
        may_assign: false,
        reply,
    })
}

/// A waker that holds the thread that wakes it.
struct Gate {
    reached: Mutex<Sender<()>>,
    released: Mutex<Receiver<()>>,
}

impl Wake for Gate {
    fn wake(self: Arc<Self>) {
        let _ = self.reached.lock().unwrap().send(());
        // It gets a message to fail, and none if the other end is dropped
        let fails = self.released.lock().unwrap().recv().is_ok();
        assert!(!fails, "the ctl slot fails");
    }
}

/// The assignments of the namespace `default`, whose only shard, 1, `leader`
/// leads.
pub(crate) fn leading(leader: &str) -> ShardAssignments {
    assignments(&[("default", &[(1, leader)])])
}

/// The assignments of `namespaces`, each with the leaders of its shards.
pub(crate) fn assignments(namespaces: &[(&str, &[(i64, &str)])]) -> ShardAssignments {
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

/// Runs the test `test` of the module `module` (its `module_path!()`) again, in a process of its own, and
/// returns whether it did: false in that process, which then runs the test.
pub(crate) fn run_alone(module: &str, test: &str) -> bool {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return false;
    }
    let (_, module) = module.split_once("::").unwrap();
    let name = format!("{module}::{test}");
    let mut child = Command::new(std::env::current_exe().unwrap());
    let output = oxia_ds_db::tests::output(child.args([name.as_str(), "--exact"]).env(CHILD, "1"));
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
    true
}

/// Runs `check` on the first of two data slots, where the ctl slot places the first shard, and
/// then `after`, once they have stopped, with the ctl slot.
pub(crate) async fn on_data_slot(
    start: Start,
    check: impl AsyncFn(&SlotContext<TestData>) + Send + Sync + 'static,
    after: impl AsyncFnOnce(SlotHandle<TestCtl>),
) {
    let check = async move |slot_ctx: &SlotContext<TestData>, _: &Barrier| {
        if slot_ctx.id() == SlotId::new(0) {
            check(slot_ctx).await;
        }
    };
    on_data_slots(start, check, after).await;
}

/// Holds the ctl slot of `slot_ctx`, which then answers nothing.
pub(crate) async fn hold_ctl(slot_ctx: &SlotContext<TestData>) -> HeldCtl {
    HeldCtl::new(slot_ctx.bridge().mailbox(CTL_SLOT)).await
}

/// The placement of the calls of a port of a data slot.
pub(crate) type TestPlacement = ShardPlacement<SlotContext<TestData>>;

/// What `placement` makes of a call for `shard`, of the server's instance, which may have it assigned or
/// not, once this is awaited.
pub(crate) async fn resolve(
    placement: &TestPlacement,
    shard: i64,
    may_assign: bool,
) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> {
    let resolved = Rc::new(Cell::new(None));
    let (placement, answer) = (placement.clone(), Rc::clone(&resolved));
    // grpc-compio alone makes the request that a placement gets, for a client's router too, on the
    // thread that calls. The call itself goes nowhere
    let router = move |request: &RouteRequest<'_>| {
        let key = RouteKey::from(shard.cast_unsigned());
        answer.set(Some(placement.resolve(key, request)));
        Route::Here
    };
    let nowhere = Endpoint::from_static("http://127.0.0.1:1");
    let client = Grpc::new(SlotAwareChannel::new(nowhere).route_by(router));
    let mut request = Request::new(Bytes::new());
    let metadata = request.metadata_mut();
    metadata.insert(METADATA_INSTANCE_ID, INSTANCE.parse().unwrap());
    let path = if may_assign { NEW_TERM } else { GET_STATUS };
    let called: Result<Response<Bytes>, _> = client.unary(request, path, BytesCodec).await;
    called.unwrap_err();
    resolved.take().unwrap()
}

/// The slot of `shard`, for such a call on the slot of `slot_ctx`, whose port knows of none yet.
pub(crate) async fn find_slot(
    slot_ctx: &SlotContext<TestData>,
    shard: i64,
    may_assign: bool,
) -> Option<SlotId> {
    let placement = ShardPlacement::new(slot_ctx.clone());
    resolve(&placement, shard, may_assign).await.await
}

/// Deletes `shard`, which the slot of `slot_ctx` has, as a call of the coordinator in `term` does.
pub(crate) async fn delete_shard(slot_ctx: &SlotContext<TestData>, shard: i64, term: i64) {
    let request = DeleteShardRequest {
        namespace: NAMESPACE.into(),
        shard,
        term,
        ..DeleteShardRequest::default()
    };
    let request = Request::new(OwnedView::from_owned(&request).unwrap());
    let deleted = CoordinationService::new(slot_ctx.clone())
        .delete_shard(request)
        .await;
    deleted.unwrap();
}
