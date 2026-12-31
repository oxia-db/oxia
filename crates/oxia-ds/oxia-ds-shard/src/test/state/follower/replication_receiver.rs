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

//! The tests of the stream of a leader, from Go's log synchronizer.

use std::cell::RefCell;
use std::pin::Pin;
use std::time::Duration;

use oxia_ds_db::Database;
use oxia_ds_db::tests::{CapturedLogs, log_to_nowhere, poll_now};
use oxia_proto::replication::Append;
use oxia_rt::{spawn, yield_now};
use oxia_stream::LocalClient;
use roble::sim::SimFs;
use tokio::sync::mpsc;

use super::*;
use crate::Shard;
use crate::log::Log;
use crate::log::WatchedOffset;
use crate::log::tests::{TempDir, append_all, entry_at};
use crate::tests::files::open_in;
use crate::transport::tests::FakeReplicationProvider;

#[compio::test]
async fn test_replication_receiver_duplicate_ack_only_synced() {
    simulate(async |env| {
        env.append_and_sync(0..3).await;
        let serving = env.serve().await;

        env.add_request(cumulative(1)).await;
        assert_eq!(env.get_response().await, 2);

        for offset in 3..5 {
            env.add_request(cumulative(offset)).await;
            assert_eq!(env.get_response().await, offset);
        }
        env.add_request(cumulative(4)).await;
        assert_eq!(env.get_response().await, 4);
        assert_eq!(env.reader.last_offset(), 4);
        serving.close().await;
    })
    .await;
}

/// An entry that the leader sends again while it is on its way to the disk gets its ack once it is
/// there, and only one.
#[compio::test]
async fn test_replication_receiver_acks_an_entry_in_flight_once_it_is_durable() {
    simulate(async |env| {
        for _ in 0..2 {
            env.add_request(append(0)).await;
        }
        let serving = env.serve().await;
        assert_eq!(env.get_response().await, 0);
        assert_eq!(env.reader.durable_offset(), 0);
        serving.close().await;
        assert!(env.responses().await.is_empty());
    })
    .await;
}

/// The acks that the call has no room for wait for it, and the close of the stream ends
/// them.
#[compio::test]
async fn test_replication_receiver_close_ends_the_acks_that_wait_for_room() {
    simulate(async |env| {
        let count = 100;
        env.append_and_sync(0..count).await;
        let serving = env.serve().await;
        let sending = {
            let caller = Rc::clone(&env.caller);
            spawn(async move {
                for offset in 0..count {
                    caller.send(append(offset).encode_to_vec()).await;
                }
            })
        };
        oxia_rt::sleep(Duration::from_millis(100)).await;

        serving.close().await;
        let acks = env.responses().await;
        assert!(!acks.is_empty());
        assert!(acks.len() < count as usize, "{}", acks.len());
        drop(sending);
    })
    .await;
}

#[compio::test]
async fn test_replication_receiver_reject_gap_on_empty_wal() {
    simulate(async |env| {
        let mut serving = env.serve().await;
        env.add_request(cumulative(5)).await;
        let err = serving.ended().await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::EntryOffsetInvalid {
                    offset: 5,
                    last: -1
                }
            ),
            "{err}"
        );
        serving.close().await;
        assert_eq!(env.reader.next_offset(), 0);
        assert!(env.responses().await.is_empty());
    })
    .await;
}

/// A member takes the commit offset of its leader up to what it holds, and remembers it all
/// for the next election.
#[compio::test]
async fn test_replication_receiver_commit_offset_advertisement() {
    simulate(async |env| {
        env.append_and_sync(0..2).await;
        let serving = env.serve().await;
        for (advertised, committed) in [(0, 0), (5, 1)] {
            env.add_request(advertisement(advertised)).await;
            env.eventually(|| env.committed.get() == committed).await;
        }
        // An advertisement alone makes no follower
        assert!(!env.follows.get());
        serving.close().await;
        assert_eq!(env.committed.get(), 1);
        let heard_offset = env.log.borrow().as_ref().unwrap().1.heard();
        assert_eq!(heard_offset, 5);
        assert!(env.responses().await.is_empty());
    })
    .await;
}

/// The first entry of a log is chained after the CRC that the leader sends with it: the
/// member has neither the entry before it nor its CRC.
#[compio::test]
async fn test_replication_receiver_chains_the_first_entry_after_the_crc_of_the_leader() {
    simulate(async |env| {
        env.reader.wal().reset(10, 0).await.unwrap();
        let serving = env.serve().await;
        for offset in 10..50 {
            let request = Append {
                previous_entry_crc: Some(1234),
                ..cumulative(offset)
            };
            env.add_request(request).await;
            assert_eq!(env.get_response().await, offset);
        }
        assert!(env.follows.get());
        let first = entry_at(env.reader.wal(), 10).await;
        assert_eq!(first.meta().previous_checksum, Some(1234));
        let second = entry_at(env.reader.wal(), 11).await;
        assert_eq!(second.meta().previous_checksum, first.meta().checksum);
        serving.close().await;
    })
    .await;
}

#[compio::test]
async fn test_replication_receiver_ends_once_the_leader_has_sent_every_entry() {
    simulate(async |env| {
        let mut serving = env.serve().await;
        env.caller.finish().await;
        serving.ended().await.unwrap();
        assert!(!serving.worker.is_streaming());
        serving.close().await;
    })
    .await;
}

#[compio::test]
async fn test_replication_receiver_fails_when_an_ack_fails() {
    for offset in [3, 1] {
        simulate(async move |mut env| {
            env.append_and_sync(0..3).await;
            let mut serving = env.serve().await;
            env.add_request(append(offset)).await;
            env.drop_caller();
            let err = serving.ended().await.unwrap_err();
            assert!(matches!(err, ShardError::StreamEnded), "{err}");
            serving.close().await;
        })
        .await;
    }
}

/// An append that fails ends the stream with its error, and acks nothing.
#[compio::test]
async fn test_replication_receiver_fails_when_an_append_fails() {
    simulate(async |env| {
        env.append_and_sync(0..1).await;
        let mut serving = env.serve().await;
        env.reader.wal().clone().close().await.unwrap();
        // Two appends in flight: the second goes with the first that fails
        for offset in 1..3 {
            env.add_request(append(offset)).await;
        }
        let err = serving.ended().await.unwrap_err();
        let closed = ShardError::LogFailed(fanwal::Error::Closed);
        assert_eq!(err.to_string(), closed.to_string());
        serving.close().await;
        assert!(env.responses().await.is_empty());
    })
    .await;
}

/// The entries in flight after the one that fails go with it: the stream has ended.
#[compio::test]
async fn the_entries_in_flight_after_one_that_fails_are_dropped() {
    simulate(async |env| {
        let (mut leader, mut task) = env.task(1);
        for offset in [1000, 1001] {
            // The log refuses any entry but the next one
            let append = task.log.append(&entry(offset));
            task.in_flight.push_back(InFlight { offset, append });
        }
        let commit = task.run(CancellationToken::new()).await;
        assert!(leader.acks.recv().await.is_none());
        assert_eq!(env.reader.next_offset(), 0);
        env.log.replace(Some((env.reader.clone(), commit)));
    })
    .await;
}

/// So does a log that can't start over at the first entry of the leader, chained after its CRC.
#[compio::test]
async fn an_empty_log_that_fails_to_start_over_ends_the_stream() {
    simulate(async |env| {
        let mut serving = env.serve().await;
        env.reader.wal().clone().close().await.unwrap();
        env.add_request(Append {
            previous_entry_crc: Some(1234),
            ..append(0)
        })
        .await;
        let err = serving.ended().await.unwrap_err();
        let closed = ShardError::LogFailed(fanwal::Error::Closed);
        assert_eq!(err.to_string(), closed.to_string());
        serving.close().await;
        assert!(env.responses().await.is_empty());
    })
    .await;
}

/// The entries in flight are durable, or dropped, once the stream is closed: the log ends
/// where the member says it does, and the stream that takes its place acks those that the
/// leader sends again.
#[compio::test]
async fn test_replication_receiver_close_waits_for_the_entries_in_flight() {
    simulate(async |env| {
        let serving = env.serve().await;
        for offset in 0..5 {
            env.add_request(append(offset)).await;
        }
        while env.reader.next_offset() == 0 {
            yield_now().await;
        }
        assert_eq!(env.reader.durable_offset(), INVALID_OFFSET);
        serving.close().await;
        assert!(env.reader.durable_offset() >= 0);
        assert_eq!(env.reader.next_offset(), env.reader.durable_offset() + 1);
    })
    .await;
}

#[compio::test]
async fn test_replication_receiver_logs_requests_at_debug_level() {
    simulate(async move |env| {
        let logs = CapturedLogs::new(tracing::Level::DEBUG);
        let serving = env.serve().await;
        for _ in 0..2 {
            env.add_request(append(0)).await;
            assert_eq!(env.get_response().await, 0);
        }
        env.add_request(advertisement(0)).await;
        env.eventually(|| env.committed.get() == 0).await;
        serving.close().await;
        let logs = logs.lines("oxia_ds_shard::state::follower::replication_receiver");
        for message in [
            "Add entry",
            "Ignoring duplicated entry",
            "Received commit-offset advertisement",
        ] {
            assert!(logs.iter().any(|line| line.contains(message)), "{logs:#?}");
        }
    })
    .await;
}

#[compio::test]
async fn test_replication_receiver_rejects_another_term_and_undecodable_messages() {
    simulate(async |env| {
        let mut serving = env.serve().await;
        env.add_request(Append {
            term: 2,
            ..Append::default()
        })
        .await;
        let err = serving.ended().await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::TermInvalid {
                    term: 2,
                    current: 1
                }
            ),
            "{err}"
        );
        serving.close().await;
    })
    .await;
    simulate(async |env| {
        let mut serving = env.serve().await;
        env.caller.send(&[0xff][..]).await;
        let err = serving.ended().await.unwrap_err();
        assert!(matches!(err, ShardError::MessageInvalid(_)), "{err}");
        serving.close().await;
    })
    .await;
}

/// A leader that reads no ack holds up nothing: the member goes on with its entries, and with what
/// it commits. The acks that wait come once it reads them: one for each entry, in their order.
#[compio::test]
async fn the_acks_that_wait_hold_up_nothing() {
    simulate(async |env| {
        let (mut leader, mut term) = env.stepped(1);
        for (offsets, last) in [(0..3, 2), (3..6, 5)] {
            for offset in offsets {
                leader.send(&append(offset));
            }
            term.run();
            env.write_up_to(last).await;
        }
        leader.send(&Append {
            cumulative_acks_supported: false,
            ..advertisement(4)
        });
        term.run();
        assert_eq!(env.committed.get(), 4);
        for offset in 0..6 {
            assert_eq!(leader.acks(), [offset]);
            term.run();
        }
        assert!(leader.acks().is_empty());
        env.log
            .replace(Some((env.reader.clone(), term.close().await)));
    })
    .await;
}

/// A leader that takes cumulative acks gets one for all the entries whose ack waited.
#[compio::test]
async fn one_cumulative_ack_is_for_all_those_that_wait() {
    simulate(async |env| {
        let (mut leader, mut term) = env.stepped(1);
        for offset in 0..6 {
            leader.send(&cumulative(offset));
            term.run();
            env.write_up_to(offset).await;
            term.run();
        }
        assert_eq!(leader.acks(), [0]);
        term.run();
        assert_eq!(leader.acks(), [5]);
        term.run();
        assert!(leader.acks().is_empty());
        env.log
            .replace(Some((env.reader.clone(), term.close().await)));
    })
    .await;
}

/// A leader that sends an entry again, from before those whose acks wait, gets the acks from it on:
/// what waits is one range of durable entries.
#[compio::test]
async fn an_entry_that_comes_again_is_acknowledged_with_those_after_it() {
    simulate(async |env| {
        env.append_and_sync(0..6).await;
        let (mut leader, mut term) = env.stepped(1);
        for offset in [4, 5, 2] {
            leader.send(&append(offset));
            term.run();
        }
        let mut acks = Vec::new();
        for _ in 0..6 {
            acks.extend(leader.acks());
            term.run();
        }
        assert_eq!(acks, [4, 2, 3, 4, 5]);
        env.log
            .replace(Some((env.reader.clone(), term.close().await)));
    })
    .await;
}

/// Every stream of a leader has this future.
#[compio::test]
async fn the_future_of_the_worker_is_small() {
    simulate(async |env| {
        let (_leader, task) = env.task(1);
        let ctx = CancellationToken::new();
        ctx.cancel();
        let run = task.run(ctx);
        let size = size_of_val(&run);
        assert!(size <= 1536, "{size}");
        env.log.replace(Some((env.reader.clone(), run.await)));
    })
    .await;
}

/// The messages that wait for either end of the call.
const AHEAD: usize = 16;

/// The log of a follower in term 1, and a call of its leader.
struct Env {
    shard: Shard<SimFs, FakeReplicationProvider>,
    /// The log, but while a worker has it.
    log: Rc<RefCell<Option<(Log, CommitOffset)>>>,
    reader: Log,
    committed: WatchedOffset,
    caller: Rc<LocalClient>,
    end: RefCell<Option<(Requests, Replies)>>,
    /// Whether the shard follows its leader.
    follows: Rc<Cell<bool>>,
}

/// The stream of the call, served.
struct Serving {
    worker: ReplicationReceiver,
    ended: Promise<Result<(), ShardError>>,
    kept: Log,
    log: Rc<RefCell<Option<(Log, CommitOffset)>>>,
}

impl Serving {
    async fn ended(&mut self) -> Result<(), ShardError> {
        (&mut self.ended).await.unwrap()
    }

    async fn close(self) {
        let commit = self.worker.close().await.unwrap();
        self.log.replace(Some((self.kept, commit)));
    }
}

/// A worker that runs only when the test says so. The disk goes on only while the test waits: until
/// then, what the worker appends is in flight.
struct Stepped {
    ctx: CancellationToken,
    task: Pin<Box<dyn Future<Output = CommitOffset>>>,
}

impl Stepped {
    /// Runs the worker until it waits.
    fn run(&mut self) {
        assert!(poll_now(self.task.as_mut()).is_pending());
    }

    /// Ends the worker, and gives back what is committed.
    async fn close(self) -> CommitOffset {
        self.ctx.cancel();
        self.task.await
    }
}

/// The leader's end of a stream.
struct Leader {
    messages: mpsc::Sender<Option<Bytes>>,
    acks: mpsc::Receiver<Bytes>,
}

impl Leader {
    fn send(&self, append: &Append) {
        let message = append.encode_to_vec().into();
        self.messages.try_send(Some(message)).unwrap();
    }

    /// The acks that it reads now, without those that wait for their room.
    fn acks(&mut self) -> Vec<i64> {
        let acks = std::iter::from_fn(|| self.acks.try_recv().ok());
        acks.map(|ack| Ack::decode_from_slice(&ack).unwrap().offset)
            .collect()
    }
}

impl Env {
    async fn serve(&self) -> Serving {
        let (log, commit) = self.log.take().unwrap();
        let stream = self.end.borrow_mut().take().unwrap();
        let (stream, ended) = LeaderStream::new(stream);
        let (ctx, shard) = (
            CancellationToken::new(),
            Rc::clone(&self.shard.inner.context),
        );
        Serving {
            worker: ReplicationReceiver::new(
                ctx,
                shard,
                1,
                log,
                commit,
                stream,
                Rc::clone(&self.follows),
            ),
            ended,
            kept: self.reader.clone(),
            log: Rc::clone(&self.log),
        }
    }

    /// What a worker has of a stream of the leader, which takes `room` acks before it reads one.
    fn task(&self, room: usize) -> (Leader, ReceiverTask<SimFs, FakeReplicationProvider>) {
        let (messages, requests) = mpsc::channel(AHEAD);
        let (replies, acks) = mpsc::channel(room);
        let (requests, replies) = (Requests::new(requests), Replies::new(replies));
        let (stream, _) = LeaderStream::new((requests, replies));
        let (log, commit) = self.log.take().unwrap();
        let task = ReceiverTask {
            shard: Rc::clone(&self.shard.inner.context),
            term: 1,
            log,
            commit,
            in_flight: VecDeque::new(),
            stream: Some(stream),
            is_open: Rc::default(),
            follows: Rc::clone(&self.follows),
            takes_cumulative_acks: false,
        };
        (Leader { messages, acks }, task)
    }

    fn stepped(&self, room: usize) -> (Leader, Stepped) {
        let (leader, task) = self.task(room);
        let ctx = CancellationToken::new();
        let task = Box::pin(task.run(ctx.clone()));
        (leader, Stepped { ctx, task })
    }

    /// Lets the disk write the entries up to `offset`, while the worker doesn't run.
    async fn write_up_to(&self, offset: i64) {
        self.eventually(|| self.reader.durable_offset() == offset)
            .await;
    }

    async fn append_and_sync(&self, offsets: std::ops::Range<i64>) {
        append_all(self.reader.wal(), offsets.map(entry)).await;
    }

    async fn add_request(&self, append: Append) {
        self.caller.send(append.encode_to_vec()).await;
    }

    async fn get_response(&self) -> i64 {
        let message = self.caller.next().await.expect("an ack");
        Ack::decode_from_slice(&message).unwrap().offset
    }

    /// The acks that the stream sent, once it ended.
    async fn responses(&self) -> Vec<i64> {
        let mut acks = Vec::new();
        while let Some(message) = self.caller.next().await {
            acks.push(Ack::decode_from_slice(&message).unwrap().offset);
        }
        acks
    }

    fn drop_caller(&mut self) {
        self.caller = Rc::new(LocalClient::open(AHEAD).0);
    }

    async fn eventually(&self, condition: impl Fn() -> bool) {
        for _ in 0..1000 {
            if condition() {
                return;
            }
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
        panic!("the condition never held");
    }
}

fn entry(offset: i64) -> LogEntry {
    LogEntry {
        term: 1,
        offset,
        value: b"v".to_vec(),
        ..LogEntry::default()
    }
}

/// The entry of `offset`, whose leader has committed none.
fn append(offset: i64) -> Append {
    Append {
        term: 1,
        entry: entry(offset).into(),
        commit_offset: INVALID_OFFSET,
        ..Append::default()
    }
}

/// The entry of `offset`, of a leader that takes an ack for the entries before it too.
fn cumulative(offset: i64) -> Append {
    Append {
        cumulative_acks_supported: true,
        ..append(offset)
    }
}

fn advertisement(commit_offset: i64) -> Append {
    Append {
        term: 1,
        commit_offset,
        cumulative_acks_supported: true,
        ..Append::default()
    }
}

async fn simulate(test: impl AsyncFnOnce(Env)) {
    let _logged = log_to_nowhere();
    let wal_dir = TempDir::new("take-entries");
    let (shard, files) = open_in(&wal_dir.0, 0).await;
    let (reader, committed) = (files.0.clone(), files.2.committed().clone());
    let (log, db, commit) = files;
    let log = Rc::new(RefCell::new(Some((log, commit))));
    let (caller, requests, replies) = LocalClient::open(AHEAD);
    test(Env {
        shard,
        log: Rc::clone(&log),
        reader,
        committed,
        follows: Rc::default(),
        caller: Rc::new(caller),
        end: RefCell::new(Some((requests, replies))),
    })
    .await;
    let (log, _) = log.take().expect("the test closed its worker");
    // A test may have closed it
    let _ = log.close().await;
    db.close().await.unwrap();
}
