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
use std::task::Poll;
use std::time::Duration;

use oxia_db::Database;
use oxia_db::tests::{CapturedLogs, log_to_nowhere, poll_now};
use oxia_proto::replication::Append;
use oxia_rt::{spawn, yield_now};
use oxia_stream::LocalClient;
use roble::sim::SimFs;

use super::*;
use crate::Role;
use crate::replication::tests::FakeReplicationProvider;
use crate::storage::log::Log;
use crate::storage::log::LogReader;
use crate::storage::log::tests::{TempDir, append_all, entry_at};
use crate::storage::replica::Replica;
use crate::storage::tests::open_in;

#[compio::test]
async fn test_upstream_duplicate_ack_only_synced() {
    simulate(async |env| {
        env.append_and_sync(0..3).await;
        let upstream = env.upstream().await;

        env.add_request(cumulative(1)).await;
        assert_eq!(env.get_response().await, 2);

        for offset in 3..5 {
            env.add_request(cumulative(offset)).await;
            assert_eq!(env.get_response().await, offset);
        }
        env.add_request(cumulative(4)).await;
        assert_eq!(env.get_response().await, 4);
        assert_eq!(env.reader.last_offset(), 4);
        upstream.close().await;
    })
    .await;
}

/// An entry that the leader sends again while it is on its way to the disk gets its ack once it is
/// there, and only one.
#[compio::test]
async fn test_upstream_acks_an_entry_in_flight_once_it_is_durable() {
    simulate(async |env| {
        for _ in 0..2 {
            env.add_request(append(0)).await;
        }
        let upstream = env.upstream().await;
        assert_eq!(env.get_response().await, 0);
        assert_eq!(env.reader.durable_offset(), 0);
        upstream.close().await;
        assert!(env.responses().await.is_empty());
    })
    .await;
}

/// The acks that the call has no room for wait for it, and the close of the stream ends
/// them.
#[compio::test]
async fn test_upstream_close_ends_the_acks_that_wait_for_room() {
    simulate(async |env| {
        let count = 100;
        env.append_and_sync(0..count).await;
        let upstream = env.upstream().await;
        let sending = {
            let caller = Rc::clone(&env.caller);
            spawn(async move {
                for offset in 0..count {
                    caller.send(append(offset).encode_to_vec()).await;
                }
            })
        };
        oxia_rt::sleep(Duration::from_millis(100)).await;

        upstream.close().await;
        let acks = env.responses().await;
        assert!(!acks.is_empty());
        assert!(acks.len() < count as usize, "{}", acks.len());
        drop(sending);
    })
    .await;
}

#[compio::test]
async fn test_upstream_reject_gap_on_empty_wal() {
    simulate(async |env| {
        let mut upstream = env.upstream().await;
        env.add_request(cumulative(5)).await;
        let err = upstream.ended().await.unwrap_err();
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
        upstream.close().await;
        assert_eq!(env.reader.next_offset(), 0);
        assert!(env.responses().await.is_empty());
    })
    .await;
}

/// A member takes the commit offset of its leader up to what it holds, and remembers it all
/// for the next election.
#[compio::test]
async fn test_upstream_commit_offset_advertisement() {
    simulate(async |env| {
        env.append_and_sync(0..2).await;
        let upstream = env.upstream().await;
        for (advertised, committed) in [(0, 0), (5, 1)] {
            env.add_request(advertisement(advertised)).await;
            env.eventually(|| env.reader.quorum_commit_offset() == committed)
                .await;
        }
        // An advertisement alone makes no follower
        assert_ne!(env.shard.role(), Role::Follower);
        upstream.close().await;
        assert_eq!(env.reader.quorum_commit_offset(), 1);
        let heard_offset = env.parts.borrow().as_ref().unwrap().0.heard_offset();
        assert_eq!(heard_offset, 5);
        assert!(env.responses().await.is_empty());
    })
    .await;
}

/// The first entry of a log is chained after the CRC that the leader sends with it: the
/// member has neither the entry before it nor its CRC.
#[compio::test]
async fn test_upstream_chains_the_first_entry_after_the_crc_of_the_leader() {
    simulate(async |env| {
        env.reader.wal().reset(10, 0).await.unwrap();
        let upstream = env.upstream().await;
        for offset in 10..50 {
            let request = Append {
                previous_entry_crc: Some(1234),
                ..cumulative(offset)
            };
            env.add_request(request).await;
            assert_eq!(env.get_response().await, offset);
        }
        assert_eq!(env.shard.role(), Role::Follower);
        let first = entry_at(env.reader.wal(), 10).await;
        assert_eq!(first.meta().previous_checksum, Some(1234));
        let second = entry_at(env.reader.wal(), 11).await;
        assert_eq!(second.meta().previous_checksum, first.meta().checksum);
        upstream.close().await;
    })
    .await;
}

#[compio::test]
async fn test_upstream_ends_once_the_leader_has_sent_every_entry() {
    simulate(async |env| {
        let mut upstream = env.upstream().await;
        env.caller.finish().await;
        upstream.ended().await.unwrap();
        assert!(!upstream.upstream.is_streaming());
        upstream.close().await;
    })
    .await;
}

#[compio::test]
async fn test_upstream_fails_when_an_ack_fails() {
    for offset in [3, 1] {
        simulate(async move |mut env| {
            env.append_and_sync(0..3).await;
            let mut upstream = env.upstream().await;
            env.add_request(append(offset)).await;
            env.drop_caller();
            let err = upstream.ended().await.unwrap_err();
            assert!(matches!(err, ShardError::StreamEnded), "{err}");
            upstream.close().await;
        })
        .await;
    }
}

/// An append that fails ends the stream with its error, and acks nothing.
#[compio::test]
async fn test_upstream_fails_when_an_append_fails() {
    simulate(async |env| {
        env.append_and_sync(0..1).await;
        let mut upstream = env.upstream().await;
        env.reader.wal().clone().close().await.unwrap();
        // Two appends in flight: the second goes with the first that fails
        for offset in 1..3 {
            env.add_request(append(offset)).await;
        }
        let err = upstream.ended().await.unwrap_err();
        let closed = ShardError::LogFailed(fanwal::Error::Closed);
        assert_eq!(err.to_string(), closed.to_string());
        upstream.close().await;
        assert!(env.responses().await.is_empty());
    })
    .await;
}

/// So does a log that can't start over at the first entry of the leader, chained after its CRC.
#[compio::test]
async fn an_empty_log_that_fails_to_start_over_ends_the_stream() {
    simulate(async |env| {
        let mut upstream = env.upstream().await;
        env.reader.wal().clone().close().await.unwrap();
        env.add_request(Append {
            previous_entry_crc: Some(1234),
            ..append(0)
        })
        .await;
        let err = upstream.ended().await.unwrap_err();
        let closed = ShardError::LogFailed(fanwal::Error::Closed);
        assert_eq!(err.to_string(), closed.to_string());
        upstream.close().await;
        assert!(env.responses().await.is_empty());
    })
    .await;
}

/// The entries in flight are durable, or dropped, once the stream is closed: the log ends
/// where the member says it does, and the stream that takes its place acks those that the
/// leader sends again.
#[compio::test]
async fn test_upstream_close_waits_for_the_entries_in_flight() {
    simulate(async |env| {
        let upstream = env.upstream().await;
        for offset in 0..5 {
            env.add_request(append(offset)).await;
        }
        while env.reader.next_offset() == 0 {
            yield_now().await;
        }
        assert_eq!(env.reader.durable_offset(), INVALID_OFFSET);
        upstream.close().await;
        assert!(env.reader.durable_offset() >= 0);
        assert_eq!(env.reader.next_offset(), env.reader.durable_offset() + 1);
    })
    .await;
}

#[compio::test]
async fn test_upstream_logs_requests_at_debug_level() {
    simulate(async move |env| {
        let logs = CapturedLogs::new(tracing::Level::DEBUG);
        let upstream = env.upstream().await;
        for _ in 0..2 {
            env.add_request(append(0)).await;
            assert_eq!(env.get_response().await, 0);
        }
        env.add_request(advertisement(0)).await;
        env.eventually(|| env.reader.quorum_commit_offset() == 0)
            .await;
        upstream.close().await;
        let logs = logs.lines("oxia_shard::state::follower::upstream");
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
async fn test_upstream_rejects_another_term_and_undecodable_messages() {
    simulate(async |env| {
        let mut upstream = env.upstream().await;
        env.add_request(Append {
            term: 2,
            ..Append::default()
        })
        .await;
        let err = upstream.ended().await.unwrap_err();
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
        upstream.close().await;
    })
    .await;
    simulate(async |env| {
        let mut upstream = env.upstream().await;
        env.caller.send(&[0xff][..]).await;
        let err = upstream.ended().await.unwrap_err();
        assert!(matches!(err, ShardError::MessageInvalid(_)), "{err}");
        upstream.close().await;
    })
    .await;
}

/// The next stream ends the one before at once, and is served once the entries in flight are
/// durable: the leader, which sends them again, then gets their acks.
#[compio::test]
async fn the_next_stream_waits_for_the_entries_in_flight() {
    simulate(async |env| {
        let mut term = env.stepped();
        let mut first = term.open(AHEAD);
        for offset in 0..3 {
            first.send(&append(offset));
        }
        term.run();
        assert_eq!(env.reader.next_offset(), 3);
        assert_eq!(env.reader.durable_offset(), INVALID_OFFSET);

        let mut next = term.open(AHEAD);
        for offset in 0..4 {
            next.send(&append(offset));
        }
        term.run();
        assert!(matches!(first.ended(), Some(Err(ShardError::StreamEnded))));
        assert!(term.upstream.is_streaming());
        assert_eq!(env.reader.next_offset(), 3, "it is served already");

        env.write_up_to(2).await;
        term.run();
        assert_eq!(next.acks(), [0, 1, 2]);
        assert_eq!(env.reader.next_offset(), 4);
        env.write_up_to(3).await;
        term.run();
        assert_eq!(next.acks(), [3]);
        assert!(next.ended().is_none());
        assert!(first.acks().is_empty());
        env.parts.replace(Some(term.close().await));
        assert!(matches!(next.ended(), Some(Err(ShardError::StreamEnded))));
    })
    .await;
}

/// A stream that the leader closes ends at once too, whatever is in flight of it: it isn't open any
/// more, and the next one still waits for its entries.
#[compio::test]
async fn a_stream_ends_before_its_last_entries_are_durable() {
    simulate(async |env| {
        let mut term = env.stepped();
        let mut first = term.open(AHEAD);
        first.send(&append(0));
        first.finish();
        term.run();
        assert!(matches!(first.ended(), Some(Ok(()))));
        assert!(!term.upstream.is_streaming());
        assert_eq!(env.reader.durable_offset(), INVALID_OFFSET);

        let mut next = term.open(AHEAD);
        next.send(&append(1));
        term.run();
        assert_eq!(env.reader.next_offset(), 1, "it is served already");
        env.write_up_to(0).await;
        term.run();
        env.write_up_to(1).await;
        term.run();
        assert_eq!(next.acks(), [1]);
        assert!(first.acks().is_empty());
        env.parts.replace(Some(term.close().await));
    })
    .await;
}

/// Of the streams that wait for the entries in flight, the last one counts. It ends as the shard
/// stops following, once these entries are durable.
#[compio::test]
async fn a_stream_that_waits_gives_way_to_the_next() {
    simulate(async |env| {
        let mut term = env.stepped();
        let first = term.open(AHEAD);
        first.send(&append(0));
        term.run();
        let mut second = term.open(AHEAD);
        term.run();
        assert!(second.ended().is_none());
        let mut third = term.open(AHEAD);
        third.send(&append(1));
        term.run();
        assert!(matches!(second.ended(), Some(Err(ShardError::StreamEnded))));
        assert!(third.ended().is_none());

        env.parts.replace(Some(term.close().await));
        assert!(matches!(third.ended(), Some(Err(ShardError::StreamEnded))));
        assert_eq!(env.reader.durable_offset(), 0);
        assert_eq!(env.reader.next_offset(), 1);
    })
    .await;
}

/// A leader that reads no ack holds up nothing: the member goes on with its entries, and with what
/// it commits. The acks that wait come once it reads them: one for each entry, in their order.
#[compio::test]
async fn the_acks_that_wait_hold_up_nothing() {
    simulate(async |env| {
        let mut term = env.stepped();
        let mut leader = term.open(1);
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
        assert_eq!(env.reader.quorum_commit_offset(), 4);
        for offset in 0..6 {
            assert_eq!(leader.acks(), [offset]);
            term.run();
        }
        assert!(leader.acks().is_empty());
        env.parts.replace(Some(term.close().await));
    })
    .await;
}

/// A leader that takes cumulative acks gets one for all the entries whose ack waited.
#[compio::test]
async fn one_cumulative_ack_is_for_all_those_that_wait() {
    simulate(async |env| {
        let mut term = env.stepped();
        let mut leader = term.open(1);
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
        env.parts.replace(Some(term.close().await));
    })
    .await;
}

/// A leader that sends an entry again, from before those whose acks wait, gets the acks from it on:
/// what waits is one range of durable entries.
#[compio::test]
async fn an_entry_that_comes_again_is_acknowledged_with_those_after_it() {
    simulate(async |env| {
        env.append_and_sync(0..6).await;
        let mut term = env.stepped();
        let mut leader = term.open(1);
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
        env.parts.replace(Some(term.close().await));
    })
    .await;
}

/// An append that fails ends the stream that brought the entry, and not the one that waits, which
/// goes on from where the log ends.
#[compio::test]
async fn a_failed_append_does_not_end_the_next_stream() {
    simulate(async |env| {
        let (log, replica) = env.parts.take().unwrap();
        let (mut upstream, mut following) = Upstream::with_loop_held_back(log, replica, None);
        let mut open = |following: &mut Following<_, _>| {
            let (caller, requests, replies) = LocalClient::open(AHEAD);
            let ended = upstream.follow(Stream { requests, replies });
            let opened = following.streams.try_recv().unwrap();
            following.on_stream(opened);
            (caller, ended)
        };
        let (_first, mut first_ended) = open(&mut following);
        // The log takes no more entries
        env.reader.wal().clone().close().await.unwrap();
        let message = append(0).encode_to_vec();
        following.on_request(Ok(Some(message.into()))).await;
        let (_next, mut next_ended) = open(&mut following);
        assert!(matches!(
            poll_now(&mut first_ended),
            Poll::Ready(Ok(Err(ShardError::StreamEnded)))
        ));
        assert!(following.stream.is_none());

        let appended = next_appended(&mut following.in_flight).await;
        appended.as_ref().unwrap_err();
        following.on_appended(appended);
        assert!(following.stream.is_some());
        assert!(poll_now(&mut next_ended).is_pending());
        drop(open);
        let ((), parts) = tokio::join!(following.run_event_loop(), upstream.close());
        env.parts.replace(Some(parts));
    })
    .await;
}

/// Every shard that follows has the future of this loop.
#[compio::test]
async fn the_future_of_the_loop_is_small() {
    simulate(async |env| {
        let (log, replica) = env.parts.take().unwrap();
        let (upstream, following) = Upstream::with_loop_held_back(log, replica, None);
        let run = following.run_event_loop();
        let size = size_of_val(&run);
        assert!(size <= 1536, "{size}");
        let ((), parts) = tokio::join!(run, upstream.close());
        env.parts.replace(Some(parts));
    })
    .await;
}

/// The messages that wait for either end of the call.
const AHEAD: usize = 16;

type Parts = (Log, Replica<SimFs, FakeReplicationProvider>);

/// A follower in term 1, and a call of its leader.
struct Env {
    shard: Rc<ShardContext<SimFs, FakeReplicationProvider>>,
    /// The log and the replica, but while an upstream has them.
    parts: Rc<RefCell<Option<Parts>>>,
    reader: LogReader,
    caller: Rc<LocalClient>,
    end: RefCell<Option<Stream>>,
}

/// The stream of the call, served.
struct Serving {
    upstream: Upstream<SimFs, FakeReplicationProvider>,
    ended: Promise<Result<(), ShardError>>,
    parts: Rc<RefCell<Option<Parts>>>,
}

impl Serving {
    async fn ended(&mut self) -> Result<(), ShardError> {
        (&mut self.ended).await.unwrap()
    }

    async fn close(self) {
        let parts = self.upstream.close().await;
        self.parts.replace(Some(parts));
    }
}

/// An upstream whose loop runs only when the test says so. The disk goes on only while the test
/// waits: until then, what the loop appends is in flight.
struct Stepped {
    upstream: Upstream<SimFs, FakeReplicationProvider>,
    following: Pin<Box<dyn Future<Output = ()>>>,
}

impl Stepped {
    /// Opens the next stream of the leader, which takes `room` acks before it reads one.
    fn open(&mut self, room: usize) -> Leader {
        let (messages, requests) = mpsc::channel(AHEAD);
        let (replies, acks) = mpsc::channel(room);
        let (requests, replies) = (Requests::new(requests), Replies::new(replies));
        let ended = self.upstream.follow(Stream { requests, replies });
        Leader {
            messages,
            acks,
            ended,
        }
    }

    /// Runs the loop until it waits.
    fn run(&mut self) {
        assert!(poll_now(self.following.as_mut()).is_pending());
    }

    /// Closes the upstream, whose loop runs to its end.
    async fn close(self) -> Parts {
        let ((), parts) = tokio::join!(self.following, self.upstream.close());
        parts
    }
}

/// The leader's end of a stream.
struct Leader {
    messages: mpsc::Sender<Option<Bytes>>,
    acks: mpsc::Receiver<Bytes>,
    ended: Promise<Result<(), ShardError>>,
}

impl Leader {
    fn send(&self, append: &Append) {
        let message = append.encode_to_vec().into();
        self.messages.try_send(Some(message)).unwrap();
    }

    /// Closes the stream: it has sent every entry.
    fn finish(&self) {
        self.messages.try_send(None).unwrap();
    }

    /// The acks that it reads now, without those that wait for their room.
    fn acks(&mut self) -> Vec<i64> {
        let acks = std::iter::from_fn(|| self.acks.try_recv().ok());
        acks.map(|ack| Ack::decode_from_slice(&ack).unwrap().offset)
            .collect()
    }

    /// How the stream ended, if it did.
    fn ended(&mut self) -> Option<Result<(), ShardError>> {
        match poll_now(&mut self.ended) {
            Poll::Ready(ended) => Some(ended.unwrap()),
            Poll::Pending => None,
        }
    }
}

impl Env {
    async fn upstream(&self) -> Serving {
        let (log, replica) = self.parts.take().unwrap();
        let mut upstream = Upstream::new(log, replica, None);
        let stream = self.end.borrow_mut().take().unwrap();
        let ended = upstream.follow(stream);
        Serving {
            upstream,
            ended,
            parts: Rc::clone(&self.parts),
        }
    }

    fn stepped(&self) -> Stepped {
        let (log, replica) = self.parts.take().unwrap();
        let (upstream, following) = Upstream::with_loop_held_back(log, replica, None);
        Stepped {
            upstream,
            following: Box::pin(following.run_event_loop()),
        }
    }

    /// Lets the disk write the entries up to `offset`, while the loop of the upstream doesn't run.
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
    let wal_dir = TempDir::new("upstream");
    let (log, replica) = open_in(&wal_dir.0, 0).await;
    let term = replica.term().number;
    replica
        .shard_ctx()
        .become_fenced(term, replica.log().clone());
    let (shard, reader) = (Rc::clone(replica.shard_ctx()), log.reader().clone());
    let parts = Rc::new(RefCell::new(Some((log, replica))));
    let (caller, requests, replies) = LocalClient::open(AHEAD);
    test(Env {
        shard,
        parts: Rc::clone(&parts),
        reader,
        caller: Rc::new(caller),
        end: RefCell::new(Some(Stream { requests, replies })),
    })
    .await;
    let (log, replica) = parts.take().expect("the test closed its upstream");
    let db = replica.into_db().await;
    // A test may have closed it
    let _ = log.close().await;
    db.close().await.unwrap();
}
