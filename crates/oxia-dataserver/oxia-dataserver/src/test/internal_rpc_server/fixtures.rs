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

use std::future::{pending, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use buffa::{Message, MessageView};
use bytes::Bytes;
use http::HeaderMap;
use oxia_error::Status;
use oxia_proto::replication::{
    BecomeLeaderRequest, BecomeLeaderRequestView, NewTermRequest, NewTermRequestView,
};
use oxia_rpc::grpc::METADATA_NAMESPACE;
use oxia_rt::Runtime;
use roble::sim::SimFs;

use crate::internal_rpc_server::serve;
use crate::router::inbox::{Inbox, ToCore, inbox};
use crate::router::method::{Port, find};
use crate::router::shards::Shards;
use crate::router::stream::{CallerEnd, CoreId, Open, ShardEnd, Streams, ToCaller};
use crate::router::table::ToControl;
use crate::router::table::Update;
use crate::rpc::rpc_provider::{ReplicationRpc, ReplicationRpcProvider};
use oxia_db::kvstore::{self, FactoryOptions, StoreEnv};
use oxia_db::tests::{Logs, poll_now};
use oxia_dscp::assignment::ShardAssignmentsDispatcher;
use oxia_dsdp::controller::shards_director::{ShardDirector, ShardsDirector};
use oxia_wal as wal;
use oxia_wal::{CommitOffsetProvider, INVALID_OFFSET};

pub(super) const NAMESPACE: &str = "default";
pub(super) const REMOVE_OBSERVER: &str = "/replication.OxiaCoordination/RemoveObserver";
pub(super) const FREEZE_SHARD: &str = "/replication.OxiaCoordination/FreezeShard";
pub(super) const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
pub(super) const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";
pub(super) const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
pub(super) const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
pub(super) const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";
pub(super) const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
pub(super) const DELETE_SHARD: &str = "/replication.OxiaCoordination/DeleteShard";
pub(super) const HANDSHAKE: &str = "/replication.OxiaCoordination/Handshake";
pub(super) const TRUNCATE: &str = "/replication.OxiaLogReplication/Truncate";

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

/// The lines that `run` logs from the module, from the info level on.
pub(super) fn capture_logs(run: impl FnOnce()) -> Vec<String> {
    // With a second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    logs.text()
        .lines()
        .filter(|line| {
            line.contains(" oxia_dscp::coordination_rpc_server::")
                || line.contains(" oxia_dsdp::replication_rpc_server::")
        })
        .map(str::to_owned)
        .collect()
}

pub(super) type Headers = &'static [(&'static str, &'static str)];

pub(super) type Sd<R = ReplicationRpcProvider> = ShardDirector<SimFs, R>;

pub(super) struct Env<R: ReplicationRpc + 'static = ReplicationRpcProvider> {
    pub(super) runtime: Runtime,
    pub(super) fs: SimFs,
    shards: Rc<Shards<Sd<R>>>,
    pub(super) streams: Rc<Streams>,
    _inbox: Inbox<ToCore>,
    _control_inbox: Inbox<ToControl>,
}

impl<R: ReplicationRpc + 'static> Env<R> {
    /// The director of `shard`, which the core runs.
    pub(super) fn shard(&self, shard: i64) -> Rc<Sd<R>> {
        self.shards.take(Update::Added {
            shard,
            core: CoreId(0),
        });
        self.shards.running(shard).unwrap()
    }

    /// The director of `shard`, whose leader leads `term` alone.
    pub(super) async fn leader(&self, shard: i64, term: i64) -> Rc<Sd<R>> {
        let director = self.shard(shard);
        let leader = director
            .get_or_create_leader(NAMESPACE, None)
            .await
            .unwrap();
        let new_term = NewTermRequest {
            shard,
            term,
            ..NewTermRequest::default()
        };
        let bytes = new_term.encode_to_vec();
        leader
            .new_term(&NewTermRequestView::decode_view(&bytes).unwrap())
            .await
            .unwrap();
        let become_leader = BecomeLeaderRequest {
            shard,
            term,
            replication_factor: 1,
            ..BecomeLeaderRequest::default()
        };
        let bytes = become_leader.encode_to_vec();
        leader
            .become_leader(
                &BecomeLeaderRequestView::decode_view(&bytes).unwrap(),
                pending(),
            )
            .await
            .unwrap();
        director
    }

    /// Opens a stream of `path` to the shard of `director`, of term 1 in the
    /// default namespace, with `headers` too.
    pub(super) fn open(
        &self,
        director: &Rc<Sd<R>>,
        path: &str,
        headers: &[(&'static str, &str)],
    ) -> (CallerEnd, ShardEnd) {
        let mut metadata = HeaderMap::new();
        metadata.insert(METADATA_NAMESPACE, NAMESPACE.parse().unwrap());
        for (key, value) in headers {
            metadata.append(*key, value.parse().unwrap());
        }
        let head = Open {
            method: find(Port::Internal, path).unwrap(),
            shard: director.shard(),
            term: Some(1),
            metadata,
            deadline: None,
        };
        self.streams.open_here(head, None)
    }

    /// Serves a stream of [`Env::open`], which the client ends at once: the
    /// status it ends with.
    pub(super) async fn stream(
        &self,
        director: &Rc<Sd<R>>,
        path: &str,
        headers: &[(&'static str, &str)],
    ) -> (Option<Bytes>, Status) {
        let (caller, end) = self.open(director, path, headers);
        caller.half_close();
        let director = Rc::clone(director);
        let served = self
            .runtime
            .spawn(async move { serve(&director, end).await });
        let status = loop {
            if let ToCaller::Close(status) = caller.next().await {
                break status;
            }
        };
        served.await;
        (None, status)
    }

    /// Calls `path` of the shard of `director` with `request` while the shard,
    /// whose leader is fenced, becomes a follower: once the leader is closed,
    /// and while the follower opens its files.
    pub(super) async fn call_while_becoming_a_follower(
        &self,
        director: &Rc<Sd<R>>,
        path: &str,
        request: &impl Message,
    ) -> (Option<Bytes>, Status) {
        let mut creating = pin!(director.get_or_create_follower(NAMESPACE, 1, None));
        let between = || director.follower().is_err() && director.leader().is_err();
        while !between() {
            self.fs.pause_at(1);
            assert!(poll_now(creating.as_mut()).is_pending());
            self.runtime.sleep(Duration::from_millis(1)).await;
        }
        let mut call = pin!(self.call(director, path, request));
        let mut created = false;
        // The call first, while the follower opens: the operation that
        // resumes is counted already
        self.fs.pause_at(2);
        let answer = poll_fn(|cx| {
            if let Poll::Ready(answer) = call.as_mut().poll(cx) {
                return Poll::Ready(answer);
            }
            if !created && let Poll::Ready(created_follower) = creating.as_mut().poll(cx) {
                created_follower.unwrap();
                created = true;
            }
            Poll::Pending
        })
        .await;
        if !created {
            creating.await.unwrap();
        }
        answer
    }

    /// Calls `path` of the shard of `director` with `request`: its response,
    /// if any, and the status it ends with.
    pub(super) async fn call(
        &self,
        director: &Rc<Sd<R>>,
        path: &str,
        request: &impl Message,
    ) -> (Option<Bytes>, Status) {
        let head = Open {
            method: find(Port::Internal, path).unwrap(),
            shard: director.shard(),
            term: None,
            metadata: HeaderMap::new(),
            deadline: None,
        };
        let request = Bytes::from(request.encode_to_vec());
        let (caller, end) = self.streams.open_here(head, Some(request));
        let director = Rc::clone(director);
        let served = self
            .runtime
            .spawn(async move { serve(&director, end).await });
        let mut response = None;
        let status = loop {
            match caller.next().await {
                ToCaller::Message(message) => response = Some(message),
                ToCaller::Close(status) => break status,
                ToCaller::NotHere(_) => panic!("the shard is here"),
            }
        };
        served.await;
        (response, status)
    }
}

/// Runs `test` on compio, on the shards
/// of a core whose followers are reached over TCP.
pub(super) fn simulate(test: impl AsyncFn(Env) + Sync) {
    let test = &test;
    oxia_db::tests::logged_test(|runtime| async move {
        let rpc = ReplicationRpcProvider::new(runtime.clone(), None, String::new);
        test(Env::new(runtime, rpc)).await;
    });
}

/// Runs `test` once on compio, on the shards of a core whose
/// followers `rpc` reaches.
pub(super) fn simulate_with<R: ReplicationRpc + 'static>(
    rpc: impl FnOnce(Runtime) -> Rc<R>,
    test: impl AsyncFnOnce(Env<R>),
) {
    oxia_db::tests::logged(|| {
        Runtime::block_on_compio(async move |runtime| {
            test(Env::new(runtime.clone(), rpc(runtime))).await
        })
        .expect("compio starts");
    });
}

impl<R: ReplicationRpc + 'static> Env<R> {
    /// The shards of a core, on a new simulated filesystem, whose followers
    /// `rpc` reaches.
    fn new(runtime: Runtime, rpc: Rc<R>) -> Self {
        let fs = SimFs::new();
        let kv = Rc::new(kvstore::Factory::new(
            StoreEnv::new(fs.clone(), runtime.clone()),
            FactoryOptions {
                data_dir: "data".into(),
                cache_size_mb: 1,
                use_wal: false,
                sync_data: false,
            },
        ));
        let wal = wal::Factory::new(
            fs.clone(),
            runtime.clone(),
            wal::FactoryOptions {
                base_dir: "wal".into(),
                ..wal::FactoryOptions::default()
            },
        );
        let assignments = Rc::new(ShardAssignmentsDispatcher::new());
        let director = ShardsDirector::new(runtime.clone(), kv, wal, rpc, assignments);
        let (control, _control_inbox) = inbox();
        let shards = Shards::new(CoreId(0), control, move |shard, entry| {
            director.new_shard(shard, Box::new(entry))
        });
        let (sender, core_inbox) = inbox();
        let streams = Streams::new(CoreId(0), vec![sender]);
        Env {
            runtime,
            fs,
            shards,
            streams,
            _inbox: core_inbox,
            _control_inbox,
        }
    }
}

/// The commit offset of a log that has no database.
pub(super) struct NoProvider;

impl CommitOffsetProvider for NoProvider {
    fn commit_offset(&self) -> i64 {
        INVALID_OFFSET
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }
}
