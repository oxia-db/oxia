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
use std::collections::{HashMap, VecDeque};
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use oxia_common::constant::{DEFAULT_NAMESPACE, METADATA_SPLIT_HASH_RANGE_MIN};
use oxia_common::rpc::grpc::Code;
use oxia_proto::replication::{EntryId, LogEntry};
use oxia_runtime::Runtime;
use tokio::sync::Notify;

use super::*;

const FOLLOWER: &str = "follower-1:6649";

#[test]
fn test_fake_replication_rpc_get_replicate_stream_acks_each_entry() {
    run(async {
        let rpc = FakeReplicationRpc::default();
        let metadata = [(METADATA_SPLIT_HASH_RANGE_MIN, "5".to_owned())];
        let stream = rpc
            .get_replicate_stream(FOLLOWER, DEFAULT_NAMESPACE, 3, 4, &metadata)
            .await
            .unwrap();
        assert_eq!(rpc.open.get(), 1);
        let opened = rpc.streams.borrow()[0].clone();
        assert_eq!(opened.follower, FOLLOWER);
        assert_eq!(opened.namespace, DEFAULT_NAMESPACE);
        assert_eq!((opened.shard, opened.term), (3, 4));
        assert_eq!(opened.metadata, metadata);
        stream.send(&append(7)).await.unwrap();
        stream.send(&append(8)).await.unwrap();
        assert_eq!(stream.recv().await.unwrap().unwrap().offset, 7);
        assert_eq!(stream.recv().await.unwrap().unwrap().offset, 8);
        assert_eq!(rpc.sent(FOLLOWER), [7, 8]);
        assert_eq!(rpc.append(FOLLOWER, 1).await.commit_offset, 7);
        drop(stream);
        assert_eq!(rpc.open.get(), 0);
    });
}

#[test]
fn test_fake_replication_rpc_get_replicate_stream_fails_from_the_hook() {
    run(async {
        let rpc = FakeReplicationRpc::default();
        *rpc.get_replicate_stream.borrow_mut() =
            Box::new(|_| Err(Status::new(Code::Unavailable, "down")));
        let stream = rpc.get_replicate_stream(FOLLOWER, DEFAULT_NAMESPACE, 1, 1, &[]);
        assert_eq!(stream.await.err().unwrap().code(), Code::Unavailable);
        assert_eq!(rpc.streams.borrow().len(), 1);
        assert_eq!(rpc.open.get(), 0);
    });
}

#[test]
fn test_fake_replicate_client_recv_returns_the_manual_replies_in_order() {
    run(async {
        let rpc = FakeReplicationRpc::default();
        rpc.manual_acks.set(true);
        rpc.ack(FOLLOWER, 1);
        let stream = rpc
            .get_replicate_stream(FOLLOWER, DEFAULT_NAMESPACE, 1, 1, &[])
            .await
            .unwrap();
        stream.send(&append(2)).await.unwrap();
        rpc.reply(FOLLOWER, Ok(None));
        rpc.reply(FOLLOWER, Err(Status::new(Code::Canceled, "gone")));
        assert_eq!(stream.recv().await.unwrap().unwrap().offset, 1);
        assert_eq!(stream.recv().await, Ok(None));
        assert_eq!(stream.recv().await.unwrap_err().code(), Code::Canceled);
        assert_eq!(rpc.entries(FOLLOWER)[0].offset, 2);
    });
}

#[test]
fn test_fake_replicate_client_send_fails_from_the_hook() {
    run(async {
        let rpc = FakeReplicationRpc::default();
        *rpc.send.borrow_mut() = Box::new(|_| Err(Status::new(Code::Aborted, "closed")));
        let stream = rpc
            .get_replicate_stream(FOLLOWER, DEFAULT_NAMESPACE, 1, 1, &[])
            .await
            .unwrap();
        assert_eq!(
            stream.send(&append(1)).await.unwrap_err().code(),
            Code::Aborted
        );
        assert!(rpc.appends(FOLLOWER).is_empty());
    });
}

#[test]
fn test_fake_replication_rpc_send_snapshot_fails_by_default() {
    run(async {
        let rpc = FakeReplicationRpc::default();
        let snapshot = rpc.send_snapshot(FOLLOWER, DEFAULT_NAMESPACE, 1, 1, &[]);
        assert_eq!(snapshot.await.err().unwrap().code(), Code::Unimplemented);
        assert_eq!(rpc.snapshots.borrow()[0].follower, FOLLOWER);
        assert_eq!(rpc.open.get(), 0);
    });
}

#[test]
fn test_fake_send_snapshot_client_sends_the_chunks_then_the_end() {
    run(async {
        let rpc = FakeReplicationRpc::default();
        *rpc.send_snapshot.borrow_mut() = Box::new(|_| Ok(()));
        let snapshot = rpc
            .send_snapshot(FOLLOWER, DEFAULT_NAMESPACE, 1, 2, &[])
            .await
            .unwrap();
        assert_eq!(rpc.open.get(), 1);
        let chunk = SnapshotChunk {
            content: vec![1; 10],
            ..Default::default()
        };
        snapshot.send(&chunk).await.unwrap();
        assert!(matches!(rpc.snapshot_event().await, SnapshotEvent::Chunk(sent) if sent == chunk));
        assert!(rpc.try_snapshot_event().is_none());
        rpc.respond_snapshot(Ok(SnapshotResponse {
            ack_offset: 9,
            ..Default::default()
        }));
        assert_eq!(snapshot.close_and_recv().await.unwrap().ack_offset, 9);
        assert!(matches!(rpc.try_snapshot_event(), Some(SnapshotEvent::End)));
        assert_eq!(rpc.snapshot_sends.get(), 1);
        assert_eq!(rpc.open.get(), 0);
    });
}

#[test]
fn test_fake_send_snapshot_client_send_blocks_while_the_snapshot_is_blocked() {
    run(async {
        let rpc = FakeReplicationRpc::default();
        *rpc.send_snapshot.borrow_mut() = Box::new(|_| Ok(()));
        rpc.block_snapshot.set(true);
        let snapshot = rpc
            .send_snapshot(FOLLOWER, DEFAULT_NAMESPACE, 1, 2, &[])
            .await
            .unwrap();
        let chunk = SnapshotChunk::default();
        let mut send = pin!(snapshot.send(&chunk));
        assert!(poll_fn(|cx| Poll::Ready(send.as_mut().poll(cx).is_pending())).await);
        assert_eq!(rpc.snapshot_sends.get(), 1);
        assert!(rpc.try_snapshot_event().is_none());
    });
}

#[test]
fn test_fake_replication_rpc_truncate_returns_the_head_by_default() {
    run(async {
        let rpc = FakeReplicationRpc::default();
        let request = TruncateRequest {
            term: 2,
            head_entry_id: EntryId {
                term: 1,
                offset: 10,
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
        let response = rpc.truncate(FOLLOWER, &request).await.unwrap();
        assert_eq!(response.head_entry_id, request.head_entry_id);
        *rpc.truncate.borrow_mut() = Box::new(|_, _| Err(Status::new(Code::Internal, "failed")));
        let status = rpc.truncate(FOLLOWER, &request).await.unwrap_err();
        assert_eq!(status.code(), Code::Internal);
        assert_eq!(rpc.truncates.borrow().len(), 2);
        assert_eq!(rpc.truncates.borrow()[1], (FOLLOWER.to_owned(), request));
    });
}

fn append(offset: i64) -> Append {
    Append {
        commit_offset: offset - 1,
        entry: LogEntry {
            offset,
            ..Default::default()
        }
        .into(),
        ..Default::default()
    }
}

fn run(test: impl Future<Output = ()>) {
    Runtime::block_on_compio(|_| test).unwrap();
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
