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

use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;

use buffa::view::OwnedView;
use buffa::{Message, MessageView};
use bytes::Bytes;
use grpc_compio::server::{Slot, SlotBridge, SlotContext, Slots};
use grpc_compio::{Request, Response};
use oxia_async::{CancellationToken, watch};
use oxia_ds_config::Config;
use oxia_ds_db::tests::Logs;
use oxia_ds_shard::tests::TempDir;
use oxia_ds_shard::transport::{
    GrpcReplicationProvider, ReplicationProvider, ReplicationProviderFactory,
};
use oxia_ds_shard::{Director, LeaderCount, Leadership, Shard, ShardControl, ShardDirector};
use oxia_error::Status;
use oxia_proto::replication::{BecomeLeaderRequest, NewTermRequest};
use oxia_proto::services::replication::oxia_coordination_server::{
    OxiaCoordination, OxiaCoordinationServer,
};
use roble::sim::SimFs;

use crate::data::handler::CoordinationService;
use crate::tests::fixtures::no_routes;
use crate::tests::local::LocalServer;
use crate::{CtlSlot, DataSlot, DataSlotConfig, SharedState};

pub(super) const NAMESPACE: &str = "default";
pub(super) const REMOVE_OBSERVER: &str = "/replication.OxiaCoordination/RemoveObserver";
pub(super) const FREEZE_SHARD: &str = "/replication.OxiaCoordination/FreezeShard";
pub(super) const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
pub(super) const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
pub(super) const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";
pub(super) const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
pub(super) const DELETE_SHARD: &str = "/replication.OxiaCoordination/DeleteShard";

pub(super) fn new_term(shard: i64, term: i64) -> NewTermRequest {
    NewTermRequest {
        namespace: NAMESPACE.into(),
        shard,
        term,
        ..NewTermRequest::default()
    }
}

pub(super) fn become_leader(shard: i64, term: i64) -> BecomeLeaderRequest {
    BecomeLeaderRequest {
        namespace: NAMESPACE.into(),
        shard,
        term,
        replication_factor: 1,
        ..BecomeLeaderRequest::default()
    }
}

/// The request with `message`, as the codec decodes it.
pub(super) fn request<V: MessageView<'static>>(message: &[u8]) -> Request<OwnedView<V>> {
    Request::new(OwnedView::decode(Bytes::copy_from_slice(message)).unwrap())
}

/// The lines that `body` logs from the module, from the info level on.
pub(super) async fn capture_logs(body: impl Future<Output = ()>) -> Vec<String> {
    // With a second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .without_time()
        .with_ansi(false)
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    let _logging = tracing::subscriber::set_default(subscriber);
    body.await;
    logs.text()
        .lines()
        .filter(|line| line.contains(" oxia_ds_slot::data::handler::coordination"))
        .map(str::to_owned)
        .collect()
}

pub(super) type Sd<R = GrpcReplicationProvider> = Shard<SimFs, R>;

pub(super) struct Env<R: ReplicationProvider + 'static = GrpcReplicationProvider> {
    pub(super) fs: SimFs,
    pub(super) director: Rc<Director<SimFs, R>>,
    slot_ctx: SlotContext<DataSlot<Director<SimFs, R>>>,
    service: CoordinationService<Director<SimFs, R>>,
    /// The directory of the logs, on the disk.
    pub(super) wal_dir: Arc<TempDir>,
}

impl<R: ReplicationProvider + 'static> Env<R> {
    /// The shard `id`, which the slot runs.
    pub(super) fn shard(&self, id: i64) -> Sd<R> {
        self.director.assign(id);
        self.director.get_or_create(id, NAMESPACE).unwrap()
    }

    /// The shard `id`, which leads `term` alone.
    pub(super) async fn leader(&self, id: i64, term: i64) -> Sd<R> {
        let shard = self.shard(id);
        shard.new_term(Some(term), None).await.unwrap();
        let leadership = Leadership {
            term,
            replication_factor: 1,
            ..Leadership::default()
        };
        shard.lead(leadership).await.unwrap();
        shard
    }

    /// A server of the service, shielded as on the internal port, for the calls of a coordinator that goes away.
    pub(super) async fn serve(&self) -> LocalServer {
        let service = CoordinationService::new(self.slot_ctx.clone());
        let service = OxiaCoordinationServer::new(service).shielded();
        LocalServer::start(|mut server| server.add_service(service)).await
    }

    /// The answer of the service to a call of `path` with `message`.
    pub(super) async fn answer(&self, path: &str, message: &[u8]) -> Result<Bytes, Status> {
        let service = &self.service;
        let answered = match path {
            NEW_TERM => service.new_term(request(message)).await,
            BECOME_LEADER => service.become_leader(request(message)).await,
            DELETE_SHARD => service.delete_shard(request(message)).await,
            ADD_FOLLOWER => service.add_follower(request(message)).await,
            REMOVE_OBSERVER => service.remove_observer(request(message)).await,
            FREEZE_SHARD => service.freeze_shard(request(message)).await,
            GET_STATUS => service.get_status(request(message)).await,
            path => unreachable!("{path} is a stream"),
        };
        answered.map(Response::into_inner)
    }

    /// Calls `path` with `request`, which names the shard: its response, if
    /// any, and the status it ends with.
    pub(super) async fn call(&self, path: &str, request: &impl Message) -> (Option<Bytes>, Status) {
        match self.answer(path, &request.encode_to_vec()).await {
            Ok(response) => (Some(response), Status::ok("")),
            Err(status) => (None, status),
        }
    }
}

/// Runs `test` on a data slot, whose followers are reached over TCP.
pub(super) async fn simulate(test: impl AsyncFn(Env) + Send + Sync + 'static) {
    simulate_with(|| GrpcReplicationProvider::new(None, String::new), test).await;
}

/// Runs `test` on a data slot, on a new simulated filesystem, whose followers the provider that
/// `replication_provider` makes reaches.
pub(super) async fn simulate_with<R: ReplicationProvider + 'static>(
    replication_provider: impl Fn() -> Rc<R> + Send + Sync + 'static,
    test: impl AsyncFn(Env<R>) + Send + Sync + 'static,
) {
    let wal_dir = TempDir::new("handler");
    let mut config = Config::default();
    config.storage.wal.dir.clone_from(&wal_dir.0);
    config.storage.database.dir = "data".into();
    config.scheduler.checksum.interval = oxia_yaml::Duration::from_secs(-1);
    config.fill_defaults();
    let ctx = CancellationToken::new();
    let bridge = SlotBridge::<CtlSlot<_>, DataSlot<Director<SimFs, R>>>::new();
    let replication_provider = Arc::new(replication_provider);
    let (test, wal_dir) = (Arc::new(test), Arc::new(wal_dir));
    let of_slot = ctx.clone();
    let data = Slots::new("data", 1)
        .mailbox(move |_: SlotContext| {
            let new_provider = Arc::clone(&replication_provider);
            let factory = ReplicationProviderFactory::new(move |_, _| new_provider());
            let config = DataSlotConfig::new(config.clone(), SimFs::new(), factory);
            // Its assignments come from nowhere
            let (shared, _) = SharedState::new(&config, Arc::default());
            // The test takes it
            FS.set(Some(config.fs.clone()));
            DataSlot::new(of_slot.clone(), &config, &shared, LeaderCount::default())
        })
        .bridge(&bridge)
        .add_server(move |slot_ctx: SlotContext<DataSlot<Director<SimFs, R>>>| {
            let (test, wal_dir) = (Arc::clone(&test), Arc::clone(&wal_dir));
            async move {
                let _logged = oxia_ds_db::tests::log_to_nowhere();
                let env = Env {
                    fs: FS.take().unwrap(),
                    director: Rc::clone(&slot_ctx.local().director),
                    service: CoordinationService::new(slot_ctx.clone()),
                    slot_ctx,
                    wal_dir,
                };
                test(env).await;
                no_routes()
            }
        })
        .serve();
    let ctl = Slot::new("ctl")
        .mailbox(move |_: SlotContext| {
            let config = Config::default().into();
            CtlSlot::new(ctx, &config, Arc::default(), None, watch().0)
        })
        .bridge(&bridge)
        .serve();
    data.ready().await.unwrap();
    data.shutdown();
    data.await.unwrap();
    ctl.shutdown();
    ctl.await.unwrap();
}

thread_local! {
    /// The filesystem of the data slot of the thread, until its test runs.
    static FS: Cell<Option<SimFs>> = const { Cell::new(None) };
}
