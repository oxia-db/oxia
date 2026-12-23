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

use std::future::pending;
use std::pin::pin;
use std::rc::Rc;

use buffa::Message;
use bytes::Bytes;
use http::HeaderMap;
use oxia_db::tests::{poll_now, put, puts};
use oxia_dsapi::headers::{METADATA_NAMESPACE, METADATA_SHARD_ID, METADATA_TERM};
use oxia_dsdp::controller::lead::leader_controller::LeaderController;
use oxia_dsdp::controller::shard_director::tests::{Env, NAMESPACE, simulate};
use oxia_dsdp::controller::term::{Leadership, Role};
use oxia_dsdp::rpc::rpc_provider::ReplicationRpcProvider;
use oxia_error::ProtocolError;
use oxia_proto::io::oxia::proto::v1::{
    ListRequest, ListResponse, NotificationsRequest, WriteRequest,
};
use oxia_proto::replication::{
    Ack, Append, BecomeLeaderRequest, DeleteShardRequest, EntryId, LogEntry, NewTermRequest,
};
use oxia_rt::Runtime;
use oxia_stream::method::{Port, find};
use oxia_stream::stream::{CallerEnd, CoreId, Letter, Open, Streams, ToCaller};
use oxia_wal::{self as wal, CommitOffsetProvider, INVALID_OFFSET};
use roble::sim::SimFs;

use super::*;
use crate::router::inbox::{Inbox, inbox};
use crate::router::shards::Shards;
use crate::router::table::{ToControl, Update};

const NEW_TERM: &str = "/replication.OxiaCoordination/NewTerm";
const BECOME_LEADER: &str = "/replication.OxiaCoordination/BecomeLeader";
const DELETE_SHARD: &str = "/replication.OxiaCoordination/DeleteShard";
const GET_STATUS: &str = "/replication.OxiaCoordination/GetStatus";
const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";

#[test]
fn test_routed_shard_open_routes_each_port_to_its_server() {
    simulate(async |env| {
        let core = Core::new(&env);
        let shard = core.place(1);
        assert_eq!(format!("{shard:?}"), "RoutedShard { shard: 1, .. }");
        let (messages, status) = core.call(&shard, NEW_TERM, new_term(1)).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert_eq!(messages.len(), 1);

        let write = "/io.oxia.proto.v1.OxiaClient/Write";
        // For the shard 1
        let request = Some(b"\x08\x01".to_vec());
        let caller = core.open(&shard, Port::Public, write, request);
        let (messages, status) = answer_of(&caller).await;
        assert!(messages.is_empty());
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader),
            "{status}"
        );
        shard.close().await;
    });
}

/// Each method of the internal port for a shard has its handler: here each
/// refuses a request that doesn't decode, or a stream without its headers. The
/// router answers the others itself.
#[test]
fn test_routed_shard_open_serves_the_methods_for_a_shard() {
    simulate(async |env| {
        let core = Core::new(&env);
        let shard = core.place(1);
        let cases = [
            (NEW_TERM, Code::Internal),
            (BECOME_LEADER, Code::Internal),
            (DELETE_SHARD, Code::Internal),
            ("/replication.OxiaCoordination/AddFollower", Code::Internal),
            (
                "/replication.OxiaCoordination/RemoveObserver",
                Code::Internal,
            ),
            ("/replication.OxiaCoordination/FreezeShard", Code::Internal),
            (GET_STATUS, Code::Internal),
            ("/replication.OxiaLogReplication/Truncate", Code::Internal),
            ("/replication.OxiaLogReplication/Replicate", Code::Unknown),
            (
                "/replication.OxiaLogReplication/SendSnapshot",
                Code::Unknown,
            ),
            (
                "/replication.OxiaCoordination/Handshake",
                Code::Unimplemented,
            ),
        ];
        for (path, code) in cases {
            let (messages, status) = core.call(&shard, path, b"\xff".to_vec()).await;
            assert!(messages.is_empty(), "{path}");
            assert_eq!(status.code(), code, "{path}: {status}");
        }
        shard.close().await;
    });
}

/// Each method of the public port for a shard has its handler: here each refuses
/// a request that doesn't decode, whether the core leads the shard or not, as
/// grpc-go decodes it before the handler looks for the leader.
#[test]
fn test_routed_shard_open_serves_the_public_methods_for_a_shard() {
    simulate(async |env| {
        let core = Core::new(&env);
        let shard = core.place(1);
        for name in PUBLIC_METHODS {
            let path = format!("{OXIA_CLIENT}{name}");
            let (messages, status) = core.call_public(&shard, &path, b"\xff".to_vec()).await;
            assert!(messages.is_empty(), "{name}");
            assert_eq!(status.code(), Code::Internal, "{name}: {status}");
        }
        let path = format!("{OXIA_CLIENT}GetShardAssignments");
        let (_, status) = core.call_public(&shard, &path, Vec::new()).await;
        assert_eq!(status.code(), Code::Unimplemented, "{status}");
        shard.close().await;
    });
}

/// A client that goes away before the shard reads its request ends the call.
#[test]
fn test_routed_shard_open_when_the_client_goes_away() {
    simulate(async |env| {
        let core = Core::new(&env);
        let shard = core.place(1);
        lead_with_an_entry(&shard).await;
        for name in PUBLIC_METHODS.into_iter().chain(["WriteStream"]) {
            let path = format!("{OXIA_CLIENT}{name}");
            let (caller, end) = core.stream(Port::Public, &path, None);
            drop(caller);
            let mut served = pin!(shard.serve_public(end));
            assert!(poll_now(served.as_mut()).is_ready(), "{name}");
        }
        shard.close().await;
    });
}

/// The clients write, on a stream too, and read what they wrote. A stream of
/// notifications ends once its client is gone.
#[test]
fn test_routed_shard_serves_the_clients() {
    simulate(async |env| {
        let core = Core::new(&env);
        let shard = core.place(1);
        lead_with_an_entry(&shard).await;

        let write = WriteRequest {
            shard: Some(1),
            ..puts(vec![put("a", "v")])
        }
        .encode_to_vec();
        let path = format!("{OXIA_CLIENT}Write");
        let (messages, status) = core.call_public(&shard, &path, write.clone()).await;
        assert_eq!((messages.len(), status.code()), (1, Code::Ok), "{status}");

        let path = format!("{OXIA_CLIENT}WriteStream");
        let caller = core.open(&shard, Port::Public, &path, None);
        for _ in 0..3 {
            caller.credit().await;
            caller.send(write.clone().into());
            assert!(matches!(caller.next().await, ToCaller::Message(_)));
        }
        caller.half_close();
        let (messages, status) = answer_of(&caller).await;
        assert!(messages.is_empty());
        assert_eq!(status.code(), Code::Ok, "{status}");

        let request = ListRequest {
            shard: Some(1),
            start_inclusive: b"a".to_vec(),
            end_exclusive: b"b".to_vec(),
            ..ListRequest::default()
        };
        let path = format!("{OXIA_CLIENT}List");
        let listed = core.call_public(&shard, &path, request.encode_to_vec());
        let (messages, status) = listed.await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        let [message] = &messages[..] else {
            panic!("{messages:?}")
        };
        let response = ListResponse::decode_from_slice(message).unwrap();
        assert_eq!(response.keys, [b"a"]);

        let request = NotificationsRequest {
            shard: 1,
            start_offset_exclusive: Some(-1),
            ..NotificationsRequest::default()
        };
        let path = format!("{OXIA_CLIENT}GetNotifications");
        let request = Some(request.encode_to_vec());
        let (caller, end) = core.stream(Port::Public, &path, request);
        let mut served = pin!(shard.serve_public(end));
        assert!(poll_now(served.as_mut()).is_pending());
        assert!(matches!(caller.next().await, ToCaller::Message(_)));
        assert!(poll_now(served.as_mut()).is_pending());
        drop(caller);
        assert!(poll_now(served.as_mut()).is_ready());
        shard.clone().close().await;
    });
}

/// The client of a stream of writes goes away while no follower takes them: the
/// stream ends, whether the client closed its side before or not.
#[test]
fn test_routed_shard_write_stream_ends_as_the_client_goes_away() {
    simulate(async |env| {
        let core = Core::new(&env);
        let shard = core.place(1);
        lead(&shard, 2).await;
        let write = puts(vec![put("a", "v")]).encode_to_vec();
        let path = format!("{OXIA_CLIENT}WriteStream");
        for half_close in [false, true] {
            let (caller, end) = core.stream(Port::Public, &path, None);
            let mut served = pin!(shard.serve_public(end));
            assert!(poll_now(served.as_mut()).is_pending());
            assert!(poll_now(pin!(caller.credit())).is_ready());
            caller.send(write.clone().into());
            assert!(poll_now(served.as_mut()).is_pending());
            if half_close {
                caller.half_close();
                assert!(poll_now(served.as_mut()).is_pending());
            }
            drop(caller);
            assert!(poll_now(served.as_mut()).is_ready());
        }
        shard.clone().close().await;
    });
}

/// The messages of a client come to the handler as it asks for them, and then
/// their end, or that the client is gone.
#[test]
fn test_shard_requests_next() {
    simulate(async |env| {
        let core = Core::new(&env);
        let path = format!("{OXIA_CLIENT}WriteStream");
        let (caller, end) = core.stream(Port::Public, &path, None);
        let mut requests = ShardRequests(&end);
        assert!(poll_now(pin!(caller.credit())).is_pending());
        assert!(poll_now(pin!(requests.next())).is_pending());
        assert!(poll_now(pin!(caller.credit())).is_ready());
        caller.send(Bytes::from_static(b"a"));
        assert!(poll_now(pin!(caller.credit())).is_pending());
        assert_eq!(requests.next().await, Ok(Some(Bytes::from_static(b"a"))));
        caller.half_close();
        assert_eq!(requests.next().await, Ok(None));
        drop(caller);
        assert_eq!(requests.next().await, Err(Cancelled));
    });
}

/// A client that goes away while it doesn't read its replies ends the call.
#[test]
fn test_reply_ends_as_a_slow_client_goes_away() {
    simulate(async |env| {
        let core = Core::new(&env);
        let path = format!("{OXIA_CLIENT}Read");
        let (caller, end) = core.stream(Port::Public, &path, Some(Vec::new()));
        let mut replied = pin!(reply(&end, async |_, replies| loop {
            replies.send(vec![0; 1 << 20]).await?;
        }));
        assert!(poll_now(replied.as_mut()).is_pending());
        assert!(matches!(caller.next().await, ToCaller::Message(_)));
        drop(caller);
        assert_eq!(replied.await.unwrap_err().code(), Code::Cancelled);
    });
}

/// A coordinator that goes away before the shard reads its request changes
/// nothing, and one that goes away after it gets no answer, but its change is
/// made.
#[test]
fn test_routed_shard_open_when_the_coordinator_goes_away() {
    simulate(async |env| {
        let core = Core::new(&env);
        let shard = core.place(1);
        let controller = shard.controller().unwrap();
        for path in [NEW_TERM, BECOME_LEADER, DELETE_SHARD, GET_STATUS] {
            let (caller, end) = core.stream(Port::Internal, path, None);
            drop(caller);
            shard.serve_internal(end).await;
        }
        assert!(controller.leader().is_err());

        let (caller, end) = core.stream(Port::Internal, NEW_TERM, Some(new_term(1)));
        env.fs.pause_at(1);
        let mut served = pin!(shard.serve_internal(end));
        assert!(poll_now(served.as_mut()).is_pending());
        drop(caller);
        served.await;
        assert_eq!(controller.leader().unwrap().role(), Role::Fenced);
        shard.clone().close().await;
    });
}

/// A coordinator that goes away while the leader waits for its followers to
/// commit the entries of its log ends the wait.
#[test]
fn test_routed_shard_become_leader_ends_as_the_coordinator_goes_away() {
    simulate(async |env| {
        let core = Core::new(&env);
        let shard = core.place(1);
        log_an_entry(&env, shard.controller().unwrap().runtime()).await;
        let (_, status) = core.call(&shard, NEW_TERM, new_term(2)).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        let head = EntryId {
            term: -1,
            offset: -1,
            ..EntryId::default()
        };
        let request = BecomeLeaderRequest {
            namespace: NAMESPACE.into(),
            shard: 1,
            term: 2,
            replication_factor: 2,
            // No one listens there
            follower_maps: [("127.0.0.1:1".to_owned(), head)].into_iter().collect(),
            ..BecomeLeaderRequest::default()
        };
        let request = Some(request.encode_to_vec());
        let (caller, end) = core.stream(Port::Internal, BECOME_LEADER, request);
        let controller = shard.controller().unwrap();
        let mut served = pin!(shard.serve_internal(end));
        assert!(poll_now(served.as_mut()).is_pending());
        drop(caller);
        served.await;
        assert_eq!(controller.leader().unwrap().role(), Role::Fenced);
        shard.clone().close().await;
    });
}

/// A shard that is deleted leaves its director, the table of its core, and the
/// control thread's, and refuses the calls that still come to it. Placed again,
/// it is a new one.
#[test]
fn test_routed_shard_leaves_the_table_once_deleted() {
    simulate(async |env| {
        let mut core = Core::new(&env);
        let shard = core.place(1);
        let (messages, status) = core.call(&shard, DELETE_SHARD, delete_shard_of(1)).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert_eq!(messages.len(), 1);
        assert!(core.shards.running(1).is_none());
        assert!(env.director.get(1).is_none());
        let left = core.control.next().await;
        assert!(
            matches!(left, Some(ToControl::Left { shard: 1 })),
            "{left:?}"
        );

        let (_, status) = core.call(&shard, GET_STATUS, Vec::new()).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable),
            "{status}"
        );
        // It has nothing left to close
        shard.close().await;

        let again = core.place(1);
        let (_, status) = core.call(&again, NEW_TERM, new_term(1)).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        again.close().await;
    });
}

/// A coordinator that goes away while its shard is deleted doesn't stop it: the
/// shard leaves the table all the same.
#[test]
fn test_routed_shard_leaves_the_table_when_the_coordinator_goes_away() {
    simulate(async |env| {
        let mut core = Core::new(&env);
        let shard = core.place(1);
        lead_with_an_entry(&shard).await;
        env.fs.pause_at(1);
        let request = Some(delete_shard_of(1));
        let caller = core.open(&shard, Port::Internal, DELETE_SHARD, request);
        // The handler starts first, and waits for the disk
        let controller = env.director.get(1).unwrap();
        controller.runtime().spawn(async {}).await;
        assert!(core.shards.running(1).is_some());
        drop(caller);
        let left = core.control.next().await;
        assert!(
            matches!(left, Some(ToControl::Left { shard: 1 })),
            "{left:?}"
        );
        assert!(core.shards.running(1).is_none());
        assert!(env.director.get(1).is_none());
    });
}

/// The follower of the shard answers the entries of its leader, until the leader
/// ends the stream, or goes away: the next leader then replicates.
#[test]
fn test_routed_shard_replicates() {
    simulate(async |env| {
        let core = Core::new(&env);
        let shard = core.place(1);
        let controller = shard.controller().unwrap();
        let follower = controller
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap();
        follower.new_term(1, None).await.unwrap();
        for offset in [0, 1] {
            let caller = core.replicate(&shard, REPLICATE);
            let append = Append {
                term: 1,
                entry: LogEntry {
                    term: 1,
                    offset,
                    ..LogEntry::default()
                }
                .into(),
                commit_offset: INVALID_OFFSET,
                ..Append::default()
            };
            caller.credit().await;
            caller.send(append.encode_to_vec().into());
            let ToCaller::Message(ack) = caller.next().await else {
                panic!("no ack")
            };
            assert_eq!(Ack::decode_from_slice(&ack).unwrap().offset, offset);
            if offset == 0 {
                caller.half_close();
                let (messages, status) = answer_of(&caller).await;
                assert!(messages.is_empty());
                assert_eq!(status.code(), Code::Ok, "{status}");
            }
        }

        // The leader of the last stream is gone. A follower that still
        // replicated would refuse the snapshot
        loop {
            let caller = core.replicate(&shard, SEND_SNAPSHOT);
            caller.half_close();
            let (_, status) = answer_of(&caller).await;
            if status.code() == Code::Ok {
                break;
            }
            controller.runtime().spawn(async {}).await;
        }
        shard.close().await;
    });
}

/// The replies of a handler go before its status.
#[test]
fn test_join_sends_the_replies_before_the_status() {
    simulate(async |env| {
        let core = Core::new(&env);
        let (caller, end) = core.stream(Port::Internal, REPLICATE, None);
        let status = join(&end, 1, async |_, replies: Replies| {
            replies.send("a").await?;
            Err(Status::new(Code::Aborted, "over"))
        })
        .await;
        end.close(status.unwrap_err());
        let (messages, status) = answer_of(&caller).await;
        assert_eq!(messages, ["a"]);
        assert_eq!(status.code(), Code::Aborted, "{status}");
    });
}

/// A client that goes away ends the call of a handler, whatever it waits for:
/// that it is gone, once it has sent all its messages or before the handler took
/// them, or room for a reply that the client doesn't read.
#[test]
fn test_join_tells_the_handler_that_the_client_is_gone() {
    simulate(async |env| {
        let core = Core::new(&env);

        let (caller, end) = core.stream(Port::Internal, REPLICATE, None);
        let mut joined = pin!(join(&end, 1, async |mut requests: Requests, _replies| {
            assert_eq!(requests.next().await, Ok(None));
            Ok(requests.next().await.map(drop)?)
        }));
        caller.half_close();
        assert!(poll_now(joined.as_mut()).is_pending());
        drop(caller);
        assert_eq!(joined.await.unwrap_err().code(), Code::Cancelled);

        let (caller, end) = core.stream(Port::Internal, REPLICATE, None);
        let mut joined = pin!(join(&end, 2, async |_requests, replies: Replies| {
            replies.client_gone().await;
            Ok(())
        }));
        // As many as can be on their way, and the one that waits for the handler
        for _ in 0..3 {
            assert!(poll_now(joined.as_mut()).is_pending());
            assert!(poll_now(pin!(caller.credit())).is_ready());
            caller.send(Bytes::from_static(b"a"));
        }
        assert!(poll_now(joined.as_mut()).is_pending());
        assert!(poll_now(pin!(caller.credit())).is_pending());
        drop(caller);
        joined.await.unwrap();

        let (caller, end) = core.stream(Port::Internal, REPLICATE, None);
        let mut joined = pin!(join(&end, 1, async |_requests, replies: Replies| loop {
            replies.send(vec![0; 1 << 20]).await?;
        }));
        assert!(poll_now(joined.as_mut()).is_pending());
        drop(caller);
        assert_eq!(joined.await.unwrap_err().code(), Code::Cancelled);
    });
}

const OXIA_CLIENT: &str = "/io.oxia.proto.v1.OxiaClient/";

/// The methods of the public port for a shard that take one request message.
const PUBLIC_METHODS: [&str; 9] = [
    "Write",
    "Read",
    "List",
    "RangeScan",
    "GetNotifications",
    "GetSequenceUpdates",
    "CreateSession",
    "KeepAlive",
    "CloseSession",
];

type TestShard = RoutedShard<SimFs, ReplicationRpcProvider>;

/// A core that runs the shards that a test places on it.
struct Core {
    shards: Rc<Shards<TestShard>>,
    /// What the core tells the control thread.
    control: Inbox<ToControl>,
    streams: Rc<Streams>,
    _inbox: Inbox<Letter>,
}

impl Core {
    fn new(env: &Env) -> Self {
        let director = Rc::clone(&env.director);
        let (sender, control) = inbox();
        let shards = Shards::new(CoreId(0), sender, move |shard, entry| {
            RoutedShard::new(&director, shard, entry)
        });
        let (sender, inbox) = inbox::<Letter>();
        let streams = Streams::new(CoreId(0), vec![sender]);
        Core {
            shards,
            control,
            streams,
            _inbox: inbox,
        }
    }

    /// Places `shard` on the core, as the control thread does.
    fn place(&self, shard: i64) -> Rc<TestShard> {
        let core = CoreId(0);
        self.shards.take(Update::Added { shard, core });
        self.shards.running(shard).unwrap()
    }

    /// A call of `path` of `port` to the shard 1, with its `request` if it has
    /// come.
    fn stream(&self, port: Port, path: &str, request: Option<Vec<u8>>) -> (CallerEnd, ShardEnd) {
        let head = Open {
            method: find(port, path).unwrap(),
            shard: 1,
            term: None,
            metadata: HeaderMap::new(),
            deadline: None,
        };
        self.streams.open_here(head, request.map(Bytes::from))
    }

    /// Has `shard` serve a call.
    fn open(
        &self,
        shard: &Rc<TestShard>,
        port: Port,
        path: &str,
        request: Option<Vec<u8>>,
    ) -> CallerEnd {
        let (caller, end) = self.stream(port, path, request);
        Rc::clone(shard).open(end);
        caller
    }

    /// Has `shard` serve a stream of `path`, of the leader of the term 1.
    fn replicate(&self, shard: &Rc<TestShard>, path: &str) -> CallerEnd {
        let mut metadata = HeaderMap::new();
        for (name, value) in [
            (METADATA_NAMESPACE, NAMESPACE),
            (METADATA_SHARD_ID, "1"),
            (METADATA_TERM, "1"),
        ] {
            metadata.insert(name, value.parse().unwrap());
        }
        let head = Open {
            method: find(Port::Internal, path).unwrap(),
            shard: 1,
            term: Some(1),
            metadata,
            deadline: None,
        };
        let (caller, end) = self.streams.open_here(head, None);
        Rc::clone(shard).open(end);
        caller
    }

    /// The answer of `shard` to a call of `path` of the internal port.
    async fn call(
        &self,
        shard: &Rc<TestShard>,
        path: &str,
        request: Vec<u8>,
    ) -> (Vec<Bytes>, Status) {
        answer_of(&self.open(shard, Port::Internal, path, Some(request))).await
    }

    /// The answer of `shard` to a call of `path` of the public port.
    async fn call_public(
        &self,
        shard: &Rc<TestShard>,
        path: &str,
        request: Vec<u8>,
    ) -> (Vec<Bytes>, Status) {
        answer_of(&self.open(shard, Port::Public, path, Some(request))).await
    }
}

/// The messages of the answer to `caller`, and the status that it ends with.
async fn answer_of(caller: &CallerEnd) -> (Vec<Bytes>, Status) {
    let mut messages = Vec::new();
    loop {
        match caller.next().await {
            ToCaller::Message(message) => messages.push(message),
            ToCaller::Close(status) => return (messages, status),
            ToCaller::NotHere(_) => panic!("the shard is here"),
        }
    }
}

fn new_term(term: i64) -> Vec<u8> {
    let request = NewTermRequest {
        namespace: NAMESPACE.into(),
        shard: 1,
        term,
        ..NewTermRequest::default()
    };
    request.encode_to_vec()
}

fn delete_shard_of(term: i64) -> Vec<u8> {
    let request = DeleteShardRequest {
        namespace: NAMESPACE.into(),
        shard: 1,
        term,
        ..DeleteShardRequest::default()
    };
    request.encode_to_vec()
}

/// Leaves an entry in the log of the shard 1, which no leader has committed.
async fn log_an_entry(env: &Env, runtime: &Runtime) {
    let options = wal::FactoryOptions {
        base_dir: "wal".into(),
        ..wal::FactoryOptions::default()
    };
    let wal = wal::Factory::new(env.fs.clone(), runtime.clone(), options);
    let log = wal.new_wal(NAMESPACE, 1, NoDatabase).await.unwrap();
    let entry = LogEntry {
        term: 1,
        offset: 0,
        ..LogEntry::default()
    };
    log.append(&entry).await.unwrap();
    log.close().await.unwrap();
}

/// The commit offset of a log that has no database.
struct NoDatabase;

impl CommitOffsetProvider for NoDatabase {
    fn commit_offset(&self) -> i64 {
        INVALID_OFFSET
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }
}

/// Has `shard` lead the term 1 alone, and write an entry.
async fn lead_with_an_entry(shard: &TestShard) {
    let leader = lead(shard, 1).await;
    leader.write(puts(vec![put("k", "v")])).await.unwrap();
}

/// Has `shard` lead the term 1, with no follower yet.
async fn lead(
    shard: &TestShard,
    replication_factor: u32,
) -> Rc<LeaderController<SimFs, ReplicationRpcProvider>> {
    let controller = shard.controller().unwrap();
    let leader = controller
        .get_or_create_leader(NAMESPACE, None)
        .await
        .unwrap();
    leader.new_term(1, None).await.unwrap();
    let leadership = Leadership {
        term: 1,
        replication_factor,
        ..Leadership::default()
    };
    leader.become_leader(&leadership, pending()).await.unwrap();
    leader
}
