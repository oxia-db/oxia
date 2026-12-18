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

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::pin;

use buffa::Message;
use oxia_common::constant::{DEFAULT_NAMESPACE, ProtocolError};
use oxia_common::rpc::grpc_server::{Call, GrpcServer, Service};
use oxia_proto::replication::{Ack, EntryId, LogEntry};
use tokio::sync::Notify;

use super::*;

/// A target that isn't `host:port`, to fail making the connection.
const INVALID_TARGET: &str = "%zz://invalid";

#[test]
fn test_replication_rpc_provider_get_replicate_stream_invalid_target() {
    run(|runtime| async move {
        let provider = ReplicationRpcProvider::new(runtime, None, String::new);
        let stream = provider.get_replicate_stream(INVALID_TARGET, DEFAULT_NAMESPACE, 1, 1, &[]);
        assert!(stream.await.is_err());
        provider.close().await;
    });
}

#[test]
fn test_replication_rpc_provider_send_snapshot_invalid_target() {
    run(|runtime| async move {
        let provider = ReplicationRpcProvider::new(runtime, None, String::new);
        let stream = provider.send_snapshot(INVALID_TARGET, DEFAULT_NAMESPACE, 1, 1, &[]);
        assert!(stream.await.is_err());
        provider.close().await;
    });
}

#[test]
fn test_replication_rpc_provider_truncate() {
    run(|runtime| async move {
        let (server, fake) = start(&runtime).await;
        let provider = ReplicationRpcProvider::new(runtime, None, || "instance-1".to_owned());
        let request = TruncateRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: 1,
            term: 2,
            head_entry_id: EntryId {
                term: 1,
                offset: 10,
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
        let response = provider.truncate(&target(&server), &request).await.unwrap();
        let head = response.head_entry_id.as_option().unwrap();
        assert_eq!((head.term, head.offset), (2, 9));
        // The same, through the trait of the leaders' calls
        let response = ReplicationRpc::truncate(&*provider, &target(&server), &request)
            .await
            .unwrap();
        assert_eq!(response.head_entry_id.offset, 9);
        assert_eq!(fake.events(), [r#"truncate Some("instance-1")"#; 2]);
        provider.close().await;
        server.close().await;
    });
}

#[test]
fn test_replication_rpc_provider_truncate_error() {
    run(|runtime| async move {
        let (server, fake) = start(&runtime).await;
        fake.fail.set(true);
        let provider = ReplicationRpcProvider::new(runtime, None, String::new);
        let request = TruncateRequest {
            term: 1,
            ..Default::default()
        };
        let status = provider
            .truncate(&target(&server), &request)
            .await
            .unwrap_err();
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        provider.close().await;
        server.close().await;
    });
}

#[test]
fn test_replication_rpc_provider_truncate_invalid_target() {
    run(|runtime| async move {
        let provider = ReplicationRpcProvider::new(runtime, None, String::new);
        let request = TruncateRequest {
            term: 1,
            ..Default::default()
        };
        assert!(provider.truncate(INVALID_TARGET, &request).await.is_err());
        provider.close().await;
    });
}

#[test]
fn test_replication_rpc_provider_get_replicate_stream_streams_the_appends_and_the_acks() {
    run(|runtime| async move {
        let (server, fake) = start(&runtime).await;
        let provider = ReplicationRpcProvider::new(runtime, None, || "instance-1".to_owned());
        let metadata = [("split-hash-range-min", "5".to_owned())];
        let follower = target(&server);
        let stream = provider
            .get_replicate_stream(&follower, "ns", 3, 4, &metadata)
            .await
            .unwrap();
        for offset in [7, 8] {
            let append = Append {
                commit_offset: offset,
                ..Default::default()
            };
            ReplicateClient::send(&stream, &append).await.unwrap();
            assert_eq!(
                ReplicateClient::recv(&stream)
                    .await
                    .unwrap()
                    .unwrap()
                    .offset,
                offset
            );
        }
        assert_eq!(ReplicateClient::recv(&stream).await, Ok(None));
        assert_eq!(
            fake.events(),
            [
                r#"replicate Some("ns") Some("3") Some("4") Some("5") Some("instance-1")"#,
                "replicate ended"
            ]
        );
        provider.close().await;
        server.close().await;
    });
}

#[test]
fn test_replication_rpc_provider_get_replicate_stream_refuses_malformed_metadata() {
    run(|runtime| async move {
        let provider = ReplicationRpcProvider::new(runtime, None, String::new);
        let metadata = [("split-hash-range-min", "bad\nvalue".to_owned())];
        let stream = provider.get_replicate_stream("127.0.0.1:1", "ns", 3, 4, &metadata);
        assert_eq!(stream.await.unwrap_err().code(), Code::Internal);
        provider.close().await;
    });
}

#[test]
fn test_replication_rpc_provider_send_snapshot_sends_the_chunks() {
    run(|runtime| async move {
        let (server, fake) = start(&runtime).await;
        let provider = ReplicationRpcProvider::new(runtime, None, String::new);
        let follower = target(&server);
        let stream = provider
            .send_snapshot(&follower, "ns", 3, 4, &[])
            .await
            .unwrap();
        for _ in 0..3 {
            let chunk = SnapshotChunk {
                content: vec![1; 100_000],
                ..Default::default()
            };
            SendSnapshotClient::send(&stream, &chunk).await.unwrap();
        }
        let response = SendSnapshotClient::close_and_recv(stream).await.unwrap();
        assert_eq!(response.ack_offset, 3);
        assert_eq!(
            fake.events(),
            [r#"snapshot Some("ns") Some("3") Some("4") None Some("")"#]
        );
        provider.close().await;
        server.close().await;
    });
}

#[test]
fn test_replicate_client_drop_cancels_the_call() {
    run(|runtime| async move {
        let (server, fake) = start(&runtime).await;
        let provider = ReplicationRpcProvider::new(runtime.clone(), None, String::new);
        let follower = target(&server);
        let stream = provider
            .get_replicate_stream(&follower, "ns", 3, 4, &[])
            .await
            .unwrap();
        let append = Append {
            commit_offset: 1,
            ..Default::default()
        };
        ReplicateClient::send(&stream, &append).await.unwrap();
        assert!(ReplicateClient::recv(&stream).await.unwrap().is_some());
        drop(stream);
        for _ in 0..10_000 {
            if fake
                .events()
                .last()
                .is_some_and(|event| event == "replicate ended")
            {
                break;
            }
            runtime.sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(fake.events().last().unwrap(), "replicate ended");
        provider.close().await;
        server.close().await;
    });
}

/// A follower's replication service, which records what it sees.
#[derive(Default)]
struct FakeReplicationServer {
    /// Whether `Truncate` fails with `ErrInvalidTerm`.
    fail: Cell<bool>,
    events: RefCell<Vec<String>>,
}

impl FakeReplicationServer {
    fn events(&self) -> Vec<String> {
        self.events.borrow().clone()
    }

    fn push(&self, event: String) {
        self.events.borrow_mut().push(event);
    }

    async fn serve(&self, mut call: Call<'_>) -> Result<(), Status> {
        let value = |name| {
            let value = call.metadata().get(name);
            value.map(|value| value.to_str().unwrap().to_owned())
        };
        let headers = format!(
            "{:?} {:?} {:?}",
            value(METADATA_NAMESPACE),
            value(METADATA_SHARD_ID),
            value(METADATA_TERM),
        );
        let split = value("split-hash-range-min");
        let instance_id = value(METADATA_INSTANCE_ID);
        match call.method() {
            TRUNCATE => {
                self.push(format!("truncate {instance_id:?}"));
                let request = TruncateRequest::decode_from_slice(&call.requests.single().await?);
                let request = request.unwrap();
                if self.fail.get() {
                    return Err(ProtocolError::InvalidTerm.into());
                }
                let offset = request.head_entry_id.as_option().unwrap().offset;
                let response = TruncateResponse {
                    head_entry_id: EntryId {
                        term: request.term,
                        offset: offset - 1,
                        ..Default::default()
                    }
                    .into(),
                    ..Default::default()
                };
                call.responses.send(response.encode_to_bytes()).await
            }
            REPLICATE => {
                self.push(format!("replicate {headers} {split:?} {instance_id:?}"));
                let _ends = Ends(self);
                for _ in 0..2 {
                    let Some(message) = call.requests.next().await? else {
                        return Ok(());
                    };
                    let append = Append::decode_from_slice(&message).unwrap();
                    let ack = Ack {
                        offset: append.commit_offset,
                        ..Default::default()
                    };
                    call.responses.send(ack.encode_to_bytes()).await?;
                }
                Ok(())
            }
            SEND_SNAPSHOT => {
                self.push(format!("snapshot {headers} {split:?} {instance_id:?}"));
                let mut count = 0;
                while let Some(message) = call.requests.next().await? {
                    SnapshotChunk::decode_from_slice(&message).unwrap();
                    count += 1;
                }
                let response = SnapshotResponse {
                    ack_offset: count,
                    ..Default::default()
                };
                call.responses.send(response.encode_to_bytes()).await
            }
            method => Err(Status::new(Code::Unimplemented, method.to_owned())),
        }
    }
}

impl Service for FakeReplicationServer {
    async fn call<'a>(&'a self, call: Call<'a>) -> Status {
        match self.serve(call).await {
            Ok(()) => Status::new(Code::Ok, ""),
            Err(status) => status,
        }
    }
}

/// Records the end of a call of `Replicate`, when its handler ends or is
/// dropped.
struct Ends<'a>(&'a FakeReplicationServer);

impl Drop for Ends<'_> {
    fn drop(&mut self) {
        self.0.push("replicate ended".to_owned());
    }
}

/// Starts a follower's replication service on a port of 127.0.0.1.
async fn start(runtime: &Runtime) -> (GrpcServer, Rc<FakeReplicationServer>) {
    let fake = Rc::new(FakeReplicationServer::default());
    let server =
        GrpcServer::start(runtime, "test", "127.0.0.1:0", Rc::clone(&fake), None, None).await;
    (server.unwrap(), fake)
}

fn target(server: &GrpcServer) -> String {
    format!("127.0.0.1:{}", server.port())
}

/// Runs `test` on a runtime of compio's.
fn run<F: Future<Output = ()>>(test: impl FnOnce(Runtime) -> F) {
    Runtime::block_on_compio(test).unwrap();
}

type OpenHook = Box<dyn FnMut(&str) -> Result<(), Status>>;
type TruncateHook = Box<dyn FnMut(&str, &TruncateRequest) -> Result<TruncateResponse, Status>>;
type SendHook = RefCell<Box<dyn FnMut(&Append) -> Result<(), Status>>>;
type Queue<T> = Rc<RefCell<VecDeque<T>>>;
type Acks = Queue<Result<Option<Ack>, Status>>;

/// The streams that a call opened: the follower, and the headers.
#[derive(Debug, Clone)]
pub(crate) struct Opened {
    pub(crate) follower: String,
    pub(crate) namespace: String,
    pub(crate) shard: i64,
    pub(crate) term: i64,
    pub(crate) metadata: Vec<(&'static str, String)>,
}

/// What a follower gets of a snapshot: its chunks, then its end.
#[derive(Debug)]
pub(crate) enum SnapshotEvent {
    Chunk(SnapshotChunk),
    End,
}

/// The followers of a leader. Each acknowledges every entry it gets, unless the
/// acks are manual; a snapshot fails unless the `send_snapshot` hook lets it
/// through, and then waits for its response.
pub(crate) struct FakeReplicationRpc {
    pub(crate) get_replicate_stream: RefCell<OpenHook>,
    pub(crate) send_snapshot: RefCell<OpenHook>,
    pub(crate) truncate: RefCell<TruncateHook>,
    pub(crate) send: Rc<SendHook>,
    pub(crate) manual_acks: Cell<bool>,
    pub(crate) block_snapshot: Rc<Cell<bool>>,
    pub(crate) streams: RefCell<Vec<Opened>>,
    pub(crate) snapshots: RefCell<Vec<Opened>>,
    pub(crate) truncates: RefCell<Vec<(String, TruncateRequest)>>,
    /// The streams and snapshots that are open.
    pub(crate) open: Rc<Cell<u32>>,
    pub(crate) snapshot_sends: Rc<Cell<u32>>,
    appends: Rc<RefCell<Vec<(String, Append)>>>,
    acks: RefCell<HashMap<String, Acks>>,
    snapshot_events: Queue<SnapshotEvent>,
    snapshot_responses: Queue<Result<SnapshotResponse, Status>>,
    changed: Rc<Notify>,
}

impl Default for FakeReplicationRpc {
    fn default() -> Self {
        Self {
            get_replicate_stream: RefCell::new(Box::new(|_| Ok(()))),
            send_snapshot: RefCell::new(Box::new(|_| {
                Err(Status::new(Code::Unimplemented, "no snapshot"))
            })),
            truncate: RefCell::new(Box::new(|_, request| {
                Ok(TruncateResponse {
                    head_entry_id: request.head_entry_id.clone(),
                    ..TruncateResponse::default()
                })
            })),
            send: Rc::new(RefCell::new(Box::new(|_| Ok(())))),
            manual_acks: Cell::default(),
            block_snapshot: Rc::default(),
            streams: RefCell::default(),
            snapshots: RefCell::default(),
            truncates: RefCell::default(),
            open: Rc::default(),
            snapshot_sends: Rc::default(),
            appends: Rc::default(),
            acks: RefCell::default(),
            snapshot_events: Rc::default(),
            snapshot_responses: Rc::default(),
            changed: Rc::default(),
        }
    }
}

impl FakeReplicationRpc {
    /// The appends that `follower` got.
    pub(crate) fn appends(&self, follower: &str) -> Vec<Append> {
        self.appends
            .borrow()
            .iter()
            .filter(|(name, _)| name == follower)
            .map(|(_, append)| append.clone())
            .collect()
    }

    /// The entries that `follower` got.
    pub(crate) fn entries(&self, follower: &str) -> Vec<LogEntry> {
        self.appends(follower)
            .into_iter()
            .filter_map(|append| append.entry.into_option())
            .collect()
    }

    /// The offsets of the entries that `follower` got.
    pub(crate) fn sent(&self, follower: &str) -> Vec<i64> {
        self.entries(follower)
            .iter()
            .map(|entry| entry.offset)
            .collect()
    }

    /// Waits for the append `index` of `follower`.
    pub(crate) async fn append(&self, follower: &str, index: usize) -> Append {
        until(&self.changed, || self.appends(follower).get(index).cloned()).await
    }

    /// Acknowledges `offset` from `follower`.
    pub(crate) fn ack(&self, follower: &str, offset: i64) {
        let ack = Ack {
            offset,
            ..Ack::default()
        };
        self.reply(follower, Ok(Some(ack)));
    }

    /// Queues `reply` for the stream of `follower`, whether open or not yet.
    pub(crate) fn reply(&self, follower: &str, reply: Result<Option<Ack>, Status>) {
        self.acks_of(follower).borrow_mut().push_back(reply);
        self.changed.notify_waiters();
    }

    /// Waits for the next event of a snapshot.
    pub(crate) async fn snapshot_event(&self) -> SnapshotEvent {
        until(&self.changed, || {
            self.snapshot_events.borrow_mut().pop_front()
        })
        .await
    }

    /// The next event of a snapshot, if any.
    pub(crate) fn try_snapshot_event(&self) -> Option<SnapshotEvent> {
        self.snapshot_events.borrow_mut().pop_front()
    }

    /// Queues `response` for the end of a snapshot.
    pub(crate) fn respond_snapshot(&self, response: Result<SnapshotResponse, Status>) {
        self.snapshot_responses.borrow_mut().push_back(response);
        self.changed.notify_waiters();
    }

    fn acks_of(&self, follower: &str) -> Acks {
        Rc::clone(
            self.acks
                .borrow_mut()
                .entry(follower.to_owned())
                .or_default(),
        )
    }
}

fn opened(
    follower: &str,
    namespace: &str,
    shard: i64,
    term: i64,
    metadata: &[(&'static str, String)],
) -> Opened {
    Opened {
        follower: follower.to_owned(),
        namespace: namespace.to_owned(),
        shard,
        term,
        metadata: metadata.to_vec(),
    }
}

impl ReplicateStreamProvider for FakeReplicationRpc {
    type Replicate = FakeReplicateClient;
    type Snapshot = FakeSendSnapshotClient;

    async fn get_replicate_stream(
        &self,
        follower: &str,
        namespace: &str,
        shard: i64,
        term: i64,
        metadata: &[(&'static str, String)],
    ) -> Result<FakeReplicateClient, Status> {
        let call = opened(follower, namespace, shard, term, metadata);
        self.streams.borrow_mut().push(call);
        (self.get_replicate_stream.borrow_mut())(follower)?;
        self.open.set(self.open.get() + 1);
        Ok(FakeReplicateClient {
            follower: follower.to_owned(),
            appends: Rc::clone(&self.appends),
            acks: self.acks_of(follower),
            auto_acks: (!self.manual_acks.get()).then(Queue::default),
            send: Rc::clone(&self.send),
            open: Rc::clone(&self.open),
            changed: Rc::clone(&self.changed),
        })
    }

    async fn send_snapshot(
        &self,
        follower: &str,
        namespace: &str,
        shard: i64,
        term: i64,
        metadata: &[(&'static str, String)],
    ) -> Result<FakeSendSnapshotClient, Status> {
        let call = opened(follower, namespace, shard, term, metadata);
        self.snapshots.borrow_mut().push(call);
        (self.send_snapshot.borrow_mut())(follower)?;
        self.open.set(self.open.get() + 1);
        Ok(FakeSendSnapshotClient {
            events: Rc::clone(&self.snapshot_events),
            responses: Rc::clone(&self.snapshot_responses),
            sends: Rc::clone(&self.snapshot_sends),
            block: Rc::clone(&self.block_snapshot),
            open: Rc::clone(&self.open),
            changed: Rc::clone(&self.changed),
        })
    }
}

impl ReplicationRpc for FakeReplicationRpc {
    async fn truncate(
        &self,
        follower: &str,
        request: &TruncateRequest,
    ) -> Result<TruncateResponse, Status> {
        self.truncates
            .borrow_mut()
            .push((follower.to_owned(), request.clone()));
        (self.truncate.borrow_mut())(follower, request)
    }
}

/// The stream of a follower: the acks of its earlier streams that it didn't
/// read are left to the next one, its automatic acks are not.
pub(crate) struct FakeReplicateClient {
    follower: String,
    appends: Rc<RefCell<Vec<(String, Append)>>>,
    acks: Acks,
    auto_acks: Option<Acks>,
    send: Rc<SendHook>,
    open: Rc<Cell<u32>>,
    changed: Rc<Notify>,
}

impl ReplicateClient for FakeReplicateClient {
    async fn send(&self, append: &Append) -> Result<(), Status> {
        (self.send.borrow_mut())(append)?;
        self.appends
            .borrow_mut()
            .push((self.follower.clone(), append.clone()));
        if let (Some(acks), Some(entry)) = (&self.auto_acks, append.entry.as_option()) {
            let ack = Ack {
                offset: entry.offset,
                ..Ack::default()
            };
            acks.borrow_mut().push_back(Ok(Some(ack)));
        }
        self.changed.notify_waiters();
        Ok(())
    }

    async fn recv(&self) -> Result<Option<Ack>, Status> {
        until(&self.changed, || {
            self.acks.borrow_mut().pop_front().or_else(|| {
                self.auto_acks
                    .as_ref()
                    .and_then(|acks| acks.borrow_mut().pop_front())
            })
        })
        .await
    }
}

impl Drop for FakeReplicateClient {
    fn drop(&mut self) {
        self.open.set(self.open.get() - 1);
    }
}

pub(crate) struct FakeSendSnapshotClient {
    events: Queue<SnapshotEvent>,
    responses: Queue<Result<SnapshotResponse, Status>>,
    sends: Rc<Cell<u32>>,
    block: Rc<Cell<bool>>,
    open: Rc<Cell<u32>>,
    changed: Rc<Notify>,
}

impl SendSnapshotClient for FakeSendSnapshotClient {
    async fn send(&self, chunk: &SnapshotChunk) -> Result<(), Status> {
        self.sends.set(self.sends.get() + 1);
        if self.block.get() {
            std::future::pending::<()>().await;
        }
        self.events
            .borrow_mut()
            .push_back(SnapshotEvent::Chunk(chunk.clone()));
        self.changed.notify_waiters();
        Ok(())
    }

    async fn close_and_recv(self) -> Result<SnapshotResponse, Status> {
        self.events.borrow_mut().push_back(SnapshotEvent::End);
        self.changed.notify_waiters();
        until(&self.changed, || self.responses.borrow_mut().pop_front()).await
    }
}

impl Drop for FakeSendSnapshotClient {
    fn drop(&mut self) {
        self.open.set(self.open.get() - 1);
    }
}

/// Waits until `ready` returns a value, checking it again on each change.
async fn until<T>(changed: &Notify, mut ready: impl FnMut() -> Option<T>) -> T {
    loop {
        let mut notified = pin!(changed.notified());
        notified.as_mut().enable();
        if let Some(value) = ready() {
            return value;
        }
        notified.await;
    }
}
