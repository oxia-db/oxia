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

use std::time::Duration;

use oxia_proto::replication::{Ack, SnapshotChunk, SnapshotResponse};
use oxia_runtime::Simulation;
use roble::sim::SimFs;
use tokio::sync::{Mutex, mpsc};

use super::*;
use crate::db::tests::Logs;
use crate::rpc::rpc_provider::SendSnapshotClient;
use crate::wal::{self, CommitOffsetProvider};

const NAMESPACE: &str = "default";
const SHARD: i64 = 2;

#[test]
fn test_follower_cursor() {
    simulate(async |mut env| {
        let tracker = Rc::new(QuorumAckTracker::new(3, INVALID_OFFSET, INVALID_OFFSET));
        env.append_entries(1).await;

        let fc = env.cursor(&tracker, INVALID_OFFSET, false);
        assert_eq!(fc.shard_id(), SHARD);
        assert_eq!(fc.ack_offset(), INVALID_OFFSET);

        let req = env.next_append().await;
        assert_eq!(req.term, 1);
        assert_eq!(req.entry.offset, 0);
        assert_eq!(req.commit_offset, INVALID_OFFSET);
        assert_eq!(fc.last_pushed(), 0);
        assert_eq!(fc.ack_offset(), INVALID_OFFSET);

        tracker.advance_head_offset(0);
        assert_eq!(fc.ack_offset(), INVALID_OFFSET);

        env.ack(0);
        env.eventually(|| fc.ack_offset() == 0).await;
        assert_eq!(tracker.commit_offset(), 0);

        env.append_entries(2).await;
        assert_eq!(fc.last_pushed(), 0);
        assert_eq!(fc.ack_offset(), 0);

        tracker.advance_head_offset(1);
        let req = env.next_append().await;
        assert_eq!(fc.last_pushed(), 1);
        assert_eq!(fc.ack_offset(), 0);
        assert_eq!(req.term, 1);
        assert_eq!(req.entry.term, 1);
        assert_eq!(req.entry.offset, 1);
        assert_eq!(req.commit_offset, 0);

        fc.close().await;
    });
}

#[test]
fn test_follower_cursor_stream_to_follower_right_before_wal_start() {
    simulate(async |mut env| {
        let n = 10;
        let entry = LogEntry {
            term: 1,
            offset: n,
            value: b"after-snapshot".to_vec(),
            timestamp: n as u64,
            ..LogEntry::default()
        };
        env.wal.append_async(&entry, Some(1)).await.unwrap();
        env.wal.sync().await.unwrap();
        let tracker = Rc::new(QuorumAckTracker::new(3, n, n - 1));

        let fc = env.cursor(&tracker, n - 1, false);
        assert_eq!(env.next_append().await.entry.offset, n);
        assert_eq!(
            env.provider.snapshots.get(),
            0,
            "the follower got a snapshot"
        );
        fc.close().await;
    });
}

#[test]
fn test_follower_cursor_stream_to_empty_follower_when_wal_complete() {
    simulate(async |mut env| {
        let n = 10;
        env.append_entries(n).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, n - 1, n - 1));

        let fc = env.cursor(&tracker, INVALID_OFFSET, false);
        for offset in 0..n {
            let req = env.next_append().await;
            assert_eq!(req.term, 1);
            assert_eq!(req.entry.offset, offset);
        }
        assert_eq!(env.provider.snapshots.get(), 0);
        fc.close().await;
    });
}

#[test]
fn test_follower_cursor_advertises_commit_offset_at_head_when_the_term_pins_it() {
    for advertise in [true, false] {
        simulate(async |mut env| {
            let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
            env.append_entries(2).await;
            let mut regular = tracker.new_cursor_acker(0).unwrap();

            let fc = env.cursor(&tracker, 0, advertise);
            let req = env.next_append().await;
            assert_eq!(req.entry.offset, 1);
            assert_eq!(req.commit_offset, 0);

            tracker.advance_head_offset(1);
            regular.ack(1);
            assert_eq!(tracker.commit_offset(), 1);

            if advertise {
                let req = env.next_append().await;
                assert!(req.entry.as_option().is_none());
                assert_eq!(req.commit_offset, 1);
            } else {
                env.no_append().await;
            }
            fc.close().await;
            tracker.close();
        });
    }
}

#[test]
fn test_new_follower_cursor_fails_without_room_in_the_tracker() {
    simulate(async |env| {
        let tracker = Rc::new(QuorumAckTracker::new(1, INVALID_OFFSET, INVALID_OFFSET));
        let err = FollowerCursor::new(
            &env.runtime,
            "f1",
            1,
            NAMESPACE,
            SHARD,
            Rc::clone(&env.provider),
            &tracker,
            Rc::clone(&env.wal),
            INVALID_OFFSET,
            false,
        )
        .unwrap_err();
        assert_eq!(
            err,
            QuorumAckError::TooManyCursors {
                replication_factor: 1
            }
        );
    });
}

#[test]
fn test_follower_cursor_retries_a_follower_that_needs_a_snapshot() {
    for (wal_first_offset, ack_offset) in [(5, INVALID_OFFSET), (10, 4)] {
        simulate(async |env| {
            let entry = LogEntry {
                term: 1,
                offset: wal_first_offset,
                value: b"v".to_vec(),
                ..LogEntry::default()
            };
            env.wal.append(&entry).await.unwrap();
            let tracker = Rc::new(QuorumAckTracker::new(
                3,
                wal_first_offset,
                wal_first_offset - 1,
            ));

            let fc = env.cursor(&tracker, ack_offset, false);
            env.runtime.sleep(Duration::from_secs(1)).await;
            assert_eq!(env.provider.streams.get(), 0);
            assert_eq!(fc.ack_offset(), ack_offset);
            fc.close().await;
        });
    }
}

#[test]
fn test_follower_cursor_restarts_when_the_follower_is_not_a_member() {
    simulate(async |mut env| {
        env.append_entries(2).await;
        let not_member = Cell::new(true);
        *env.provider.get_replicate_stream.borrow_mut() = Box::new(move || {
            if not_member.replace(false) {
                return Err(ProtocolError::NodeIsNotMember.into());
            }
            Ok(())
        });
        let tracker = Rc::new(QuorumAckTracker::new(3, 1, 0));

        let fc = env.cursor(&tracker, 0, false);
        assert_eq!(env.next_append().await.entry.offset, 0);
        assert_eq!(fc.ack_offset(), INVALID_OFFSET);
        fc.close().await;
    });
}

#[test]
fn test_follower_cursor_retries_the_entries_when_they_cant_be_streamed() {
    for error in [
        Status::new(Code::Unknown, "injected"),
        Status::new(Code::Canceled, "canceled"),
    ] {
        simulate(async |mut env| {
            env.append_entries(1).await;
            let fail_send = Cell::new(Some(error.clone()));
            *env.provider.send.borrow_mut() =
                Box::new(move |_| fail_send.take().map_or(Ok(()), Err));
            let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));

            let fc = env.cursor(&tracker, INVALID_OFFSET, false);
            assert_eq!(env.next_append().await.entry.offset, 0);
            assert_eq!(env.provider.streams.get(), 2);
            fc.close().await;
        });
    }
}

#[test]
fn test_follower_cursor_retries_when_the_commit_advertisement_fails() {
    simulate(async |mut env| {
        env.append_entries(2).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        let mut regular = tracker.new_cursor_acker(0).unwrap();
        let fail_advertisement = Rc::new(Cell::new(true));
        *env.provider.send.borrow_mut() = Box::new({
            let fail_advertisement = Rc::clone(&fail_advertisement);
            move |req| {
                if req.entry.as_option().is_none() && fail_advertisement.replace(false) {
                    return Err(Status::new(Code::Unknown, "injected"));
                }
                Ok(())
            }
        });

        let fc = env.cursor(&tracker, 0, true);
        assert_eq!(env.next_append().await.entry.offset, 1);

        tracker.advance_head_offset(1);
        regular.ack(1);
        let req = env.next_append().await;
        assert_eq!(req.entry.offset, 1);
        assert_eq!(req.commit_offset, 1);
        assert!(!fail_advertisement.get());
        assert_eq!(env.provider.streams.get(), 2);
        fc.close().await;
    });
}

#[test]
fn test_follower_cursor_keeps_streaming_when_the_acks_end() {
    simulate(async |mut env| {
        env.append_entries(1).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        env.acks.send(Ok(None)).unwrap();

        let fc = env.cursor(&tracker, 0, false);
        env.eventually(|| env.provider.streams.get() == 1).await;
        env.runtime.sleep(Duration::from_millis(100)).await;

        env.append_entries(2).await;
        tracker.advance_head_offset(1);
        assert_eq!(env.next_append().await.entry.offset, 1);
        assert_eq!(env.provider.streams.get(), 1);
        fc.close().await;
    });
}

#[test]
fn test_follower_cursor_logs_the_entries_at_debug_level() {
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        simulate(async |mut env| {
            env.append_entries(1).await;
            let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));

            let fc = env.cursor(&tracker, INVALID_OFFSET, false);
            env.next_append().await;
            env.ack(0);
            env.eventually(|| fc.ack_offset() == 0).await;
            fc.close().await;
        });
    });
    let logs = logs.text();
    assert!(logs.contains("Sending entries to follower"), "{logs}");
    assert!(logs.contains("Received ack"), "{logs}");
}

#[test]
fn test_follower_cursor_close_cancels_the_stream() {
    simulate(async |mut env| {
        env.append_entries(1).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));

        let fc = env.cursor(&tracker, 0, false);
        env.eventually(|| env.provider.streams.get() == 1).await;
        fc.close().await;
        assert_eq!(env.provider.open.get(), 0);
        env.no_append().await;
    });
}

type Acks = mpsc::UnboundedReceiver<Result<Option<Ack>, Status>>;

struct Env {
    runtime: Runtime,
    wal: Rc<Wal<SimFs>>,
    provider: Rc<FakeProvider>,
    appends: mpsc::UnboundedReceiver<Append>,
    acks: mpsc::UnboundedSender<Result<Option<Ack>, Status>>,
}

impl Env {
    fn cursor(
        &self,
        tracker: &Rc<QuorumAckTracker>,
        ack_offset: i64,
        advertise: bool,
    ) -> FollowerCursor {
        FollowerCursor::new(
            &self.runtime,
            "f1",
            1,
            NAMESPACE,
            SHARD,
            Rc::clone(&self.provider),
            tracker,
            Rc::clone(&self.wal),
            ack_offset,
            advertise,
        )
        .unwrap()
    }

    async fn append_entries(&self, count: i64) {
        for offset in self.wal.last_offset() + 1..count {
            let entry = LogEntry {
                term: 1,
                offset,
                value: b"v".to_vec(),
                ..LogEntry::default()
            };
            self.wal.append(&entry).await.unwrap();
        }
    }

    async fn next_append(&mut self) -> Append {
        self.runtime
            .timeout(Duration::from_secs(10), self.appends.recv())
            .await
            .expect("the follower got no append")
            .unwrap()
    }

    async fn no_append(&mut self) {
        let append = self
            .runtime
            .timeout(Duration::from_millis(100), self.appends.recv())
            .await;
        assert!(append.is_err(), "unexpected append: {append:?}");
    }

    fn ack(&self, offset: i64) {
        let ack = Ack {
            offset,
            ..Ack::default()
        };
        self.acks.send(Ok(Some(ack))).unwrap();
    }

    async fn eventually(&self, condition: impl Fn() -> bool) {
        for _ in 0..1000 {
            if condition() {
                return;
            }
            self.runtime.sleep(Duration::from_millis(10)).await;
        }
        panic!("the condition never held");
    }
}

type SendHook = RefCell<Box<dyn FnMut(&Append) -> Result<(), Status>>>;

struct FakeProvider {
    appends: mpsc::UnboundedSender<Append>,
    acks: Rc<Mutex<Acks>>,
    streams: Cell<u32>,
    open: Rc<Cell<u32>>,
    snapshots: Cell<u32>,
    get_replicate_stream: RefCell<Box<dyn FnMut() -> Result<(), Status>>>,
    send: Rc<SendHook>,
}

impl ReplicateStreamProvider for FakeProvider {
    type Replicate = FakeStream;
    type Snapshot = NoSnapshot;

    async fn get_replicate_stream(
        &self,
        follower: &str,
        namespace: &str,
        shard: i64,
        term: i64,
        metadata: &[(&'static str, String)],
    ) -> Result<FakeStream, Status> {
        assert_eq!(
            (follower, namespace, shard, term),
            ("f1", NAMESPACE, SHARD, 1)
        );
        assert!(metadata.is_empty());
        self.streams.set(self.streams.get() + 1);
        (self.get_replicate_stream.borrow_mut())()?;
        self.open.set(self.open.get() + 1);
        Ok(FakeStream {
            appends: self.appends.clone(),
            acks: Rc::clone(&self.acks),
            open: Rc::clone(&self.open),
            send: Rc::clone(&self.send),
        })
    }

    async fn send_snapshot(
        &self,
        _: &str,
        _: &str,
        _: i64,
        _: i64,
        _: &[(&'static str, String)],
    ) -> Result<NoSnapshot, Status> {
        self.snapshots.set(self.snapshots.get() + 1);
        Err(Status::new(Code::Unimplemented, "no snapshot"))
    }
}

struct FakeStream {
    appends: mpsc::UnboundedSender<Append>,
    acks: Rc<Mutex<Acks>>,
    open: Rc<Cell<u32>>,
    send: Rc<SendHook>,
}

impl ReplicateClient for FakeStream {
    async fn send(&self, append: &Append) -> Result<(), Status> {
        (self.send.borrow_mut())(append)?;
        let _ = self.appends.send(append.clone());
        Ok(())
    }

    async fn recv(&self) -> Result<Option<Ack>, Status> {
        match self.acks.lock().await.recv().await {
            Some(ack) => ack,
            None => std::future::pending().await,
        }
    }
}

impl Drop for FakeStream {
    fn drop(&mut self) {
        self.open.set(self.open.get() - 1);
    }
}

pub(crate) enum NoSnapshot {}

impl SendSnapshotClient for NoSnapshot {
    async fn send(&self, _: &SnapshotChunk) -> Result<(), Status> {
        match *self {}
    }

    async fn close_and_recv(self) -> Result<SnapshotResponse, Status> {
        match self {}
    }
}

struct NoProvider;

impl CommitOffsetProvider for NoProvider {
    fn commit_offset(&self) -> i64 {
        INVALID_OFFSET
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }
}

fn simulate(test: impl AsyncFnOnce(Env)) {
    let simulation = Simulation::new(1);
    let runtime = simulation.runtime();
    let factory = wal::Factory::new(
        SimFs::new(),
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: "wal".into(),
            log: wal::Options {
                segment_size: 128 * 1024,
                sync_data: true,
            },
            ..wal::FactoryOptions::default()
        },
    );
    simulation.block_on(async {
        let wal = factory.new_wal(NAMESPACE, SHARD, NoProvider).await.unwrap();
        let (appends, appends_rx) = mpsc::unbounded_channel();
        let (acks, acks_rx) = mpsc::unbounded_channel();
        let provider = Rc::new(FakeProvider {
            appends,
            acks: Rc::new(Mutex::new(acks_rx)),
            streams: Cell::new(0),
            open: Rc::default(),
            snapshots: Cell::new(0),
            get_replicate_stream: RefCell::new(Box::new(|| Ok(()))),
            send: Rc::new(RefCell::new(Box::new(|_| Ok(())))),
        });
        test(Env {
            runtime: runtime.clone(),
            wal: Rc::clone(&wal),
            provider,
            appends: appends_rx,
            acks,
        })
        .await;
        wal.close().await.unwrap();
    });
}
