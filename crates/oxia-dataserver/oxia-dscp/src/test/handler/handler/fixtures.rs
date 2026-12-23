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

use buffa::Message;
use bytes::Bytes;
use http::HeaderMap;
use oxia_dsapi::headers::METADATA_NAMESPACE;
use oxia_error::Status;
use oxia_proto::replication::{BecomeLeaderRequest, NewTermRequest};
use oxia_rt::Runtime;
use roble::sim::SimFs;

use crate::handler;
use oxia_db::kvstore::{self, FactoryOptions, StoreEnv};
use oxia_db::tests::{Logs, poll_now};
use oxia_dsapi::assignment::ShardAssignmentsDispatcher;
use oxia_dsdp::controller::shard_director::{ShardController, ShardDirector};
use oxia_dsdp::controller::term::Leadership;
use oxia_dsdp::handler::public::ok;
use oxia_dsdp::handler::replication;
use oxia_dsdp::rpc::rpc_provider::{ReplicationRpc, ReplicationRpcProvider};
use oxia_stream::inbox::{Inbox, inbox};
use oxia_stream::method::{Port, find};
use oxia_stream::stream::{CallerEnd, CoreId, Letter, Open, ShardEnd, Streams, ToCaller};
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
            line.contains(" oxia_dscp::handler::")
                || line.contains(" oxia_dsdp::handler::replication::")
        })
        .map(str::to_owned)
        .collect()
}

pub(super) type Headers = &'static [(&'static str, &'static str)];

pub(super) type Sd<R = ReplicationRpcProvider> = ShardController<SimFs, R>;

pub(super) struct Env<R: ReplicationRpc + 'static = ReplicationRpcProvider> {
    pub(super) runtime: Runtime,
    pub(super) fs: SimFs,
    pub(super) director: Rc<ShardDirector<SimFs, R>>,
    pub(super) streams: Rc<Streams>,
    _inbox: Inbox<Letter>,
}

/// Serves `stream`, a call of a leader to the shard of `director`, with the
/// handler of its method, as the data server does.
pub(super) async fn serve<R: ReplicationRpc + 'static>(director: &Sd<R>, stream: ShardEnd) {
    let status = match stream.head().method.name {
        "Replicate" => return replication::replicate(director, stream).await,
        "SendSnapshot" => return replication::send_snapshot(director, stream).await,
        "Truncate" => replication::truncate(director, &stream).await,
        name => unreachable!("{name} takes no stream"),
    };
    stream.close(status.err().unwrap_or_else(ok));
}

impl<R: ReplicationRpc + 'static> Env<R> {
    /// The controller of `shard`, which the core runs.
    pub(super) fn shard(&self, shard: i64) -> Rc<Sd<R>> {
        self.director.get_or_create(shard).unwrap()
    }

    /// The director of `shard`, whose leader leads `term` alone.
    pub(super) async fn leader(&self, shard: i64, term: i64) -> Rc<Sd<R>> {
        let director = self.shard(shard);
        let leader = director
            .get_or_create_leader(NAMESPACE, None)
            .await
            .unwrap();
        leader.new_term(term, None).await.unwrap();
        let leadership = Leadership {
            term,
            replication_factor: 1,
            ..Leadership::default()
        };
        leader.become_leader(&leadership, pending()).await.unwrap();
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

    /// The answer of the handler of `path`, a method of the coordinator, to
    /// `message`.
    pub(super) async fn answer(&self, path: &str, message: &[u8]) -> Result<Bytes, Status> {
        let director = &*self.director;
        match path {
            NEW_TERM => handler::new_term(director, message).await,
            BECOME_LEADER => handler::become_leader(director, message, pending()).await,
            DELETE_SHARD => {
                let leave = async |shard| director.remove(shard);
                handler::delete_shard(director, message, leave).await
            }
            ADD_FOLLOWER => handler::add_follower(director, message).await,
            REMOVE_OBSERVER => handler::remove_observer(director, message).await,
            FREEZE_SHARD => handler::freeze_shard(director, message).await,
            GET_STATUS => handler::get_status(director, message).await,
            path => unreachable!("{path} is not the coordinator's"),
        }
    }

    /// Calls `path` of the shard of `director` with `request`: its response,
    /// if any, and the status it ends with.
    pub(super) async fn call(
        &self,
        director: &Rc<Sd<R>>,
        path: &str,
        request: &impl Message,
    ) -> (Option<Bytes>, Status) {
        if path != TRUNCATE {
            return match self.answer(path, &request.encode_to_vec()).await {
                Ok(response) => (Some(response), ok()),
                Err(status) => (None, status),
            };
        }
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
        let rpc = ReplicationRpcProvider::new(None, String::new);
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
        let director = ShardDirector::new(runtime.clone(), kv, wal, rpc, assignments);
        let (sender, core_inbox) = inbox::<Letter>();
        let streams = Streams::new(CoreId(0), vec![sender]);
        Env {
            runtime,
            fs,
            director,
            streams,
            _inbox: core_inbox,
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
