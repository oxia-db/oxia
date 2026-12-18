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

use std::path::Path;

use oxia_common::compare::Encoder;
use oxia_proto::replication::{Ack, SnapshotChunk, SnapshotResponse};
use oxia_runtime::Simulation;
use roble::Disk;
use roble::sim::SimFs;
use tokio::sync::{Mutex, mpsc};

use super::*;
use crate::db::kvstore::tests::metric;
use crate::db::kvstore::{self, StoreEnv};
use crate::db::tests::{Logs, put, puts, write};
use crate::rpc::rpc_provider::SendSnapshotClient;
use crate::wal::{self, CommitOffsetProvider};

const NAMESPACE: &str = "default";
const SHARD: i64 = 2;

#[test]
fn test_follower_cursor_split_metadata() {
    let child = Int32HashRange {
        min_hash_inclusive: 0,
        max_hash_inclusive: 100,
        ..Int32HashRange::default()
    };
    let parent = Int32HashRange {
        min_hash_inclusive: 0,
        max_hash_inclusive: 200,
        ..Int32HashRange::default()
    };
    let pairs = |pairs: &[(&'static str, &str)]| {
        pairs
            .iter()
            .map(|(key, value)| (*key, value.to_string()))
            .collect::<Vec<_>>()
    };
    assert_eq!(split_metadata(None, None), pairs(&[]));
    assert_eq!(
        split_metadata(Some(&child), None),
        pairs(&[
            (METADATA_SPLIT_HASH_RANGE_MIN, "0"),
            (METADATA_SPLIT_HASH_RANGE_MAX, "100"),
        ])
    );
    assert_eq!(
        split_metadata(Some(&child), Some(&parent)),
        pairs(&[
            (METADATA_SPLIT_HASH_RANGE_MIN, "0"),
            (METADATA_SPLIT_HASH_RANGE_MAX, "100"),
            (METADATA_SPLIT_PARENT_HASH_RANGE_MIN, "0"),
            (METADATA_SPLIT_PARENT_HASH_RANGE_MAX, "200"),
        ])
    );
}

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
fn test_observer_follower_cursor_advertises_commit_offset_at_head() {
    simulate(async |mut env| {
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        env.append_entries(2).await;
        let mut regular = tracker.new_cursor_acker(0).unwrap();

        let fc = env.observer(&tracker, 0);
        let req = env.next_append().await;
        assert_eq!(req.entry.offset, 1);
        assert_eq!(req.commit_offset, 0);
        assert_eq!(
            *env.provider.metadata.borrow(),
            vec![
                (METADATA_SPLIT_HASH_RANGE_MIN, "0".to_owned()),
                (METADATA_SPLIT_HASH_RANGE_MAX, "100".to_owned()),
            ]
        );

        tracker.advance_head_offset(1);
        regular.ack(1);
        assert_eq!(tracker.commit_offset(), 1);

        let req = env.next_append().await;
        assert!(req.entry.as_option().is_none());
        assert_eq!(req.commit_offset, 1);
        assert_eq!(req.term, 1);

        env.no_append().await;
        fc.close().await;
        tracker.close();
    });
}

#[test]
fn test_observer_follower_cursor_seeds_child_with_an_entry() {
    simulate(async |mut env| {
        let tracker = Rc::new(QuorumAckTracker::new(3, INVALID_OFFSET, INVALID_OFFSET));
        env.append_entries(1).await;
        let mut regular = tracker.new_cursor_acker(INVALID_OFFSET).unwrap();

        let fc = env.observer(&tracker, INVALID_OFFSET);
        env.runtime.sleep(Duration::from_millis(100)).await;
        assert_eq!(
            env.provider.snapshots.get(),
            0,
            "snapshot sent before the first commit"
        );
        assert!(
            env.appends.try_recv().is_err(),
            "entries sent before the first commit"
        );

        tracker.advance_head_offset(0);
        regular.ack(0);

        // The first snapshot is taken before the database applies entry 0
        for ack_offset in [INVALID_OFFSET, 0] {
            let chunks = env.next_snapshot().await;
            assert!(chunks.iter().all(|chunk| chunk.term == 1));
            env.snapshot_responses
                .send(Ok(SnapshotResponse {
                    ack_offset,
                    ..SnapshotResponse::default()
                }))
                .unwrap();
        }
        assert_eq!(
            *env.provider.snapshot_metadata.borrow(),
            vec![
                (METADATA_SPLIT_HASH_RANGE_MIN, "0".to_owned()),
                (METADATA_SPLIT_HASH_RANGE_MAX, "100".to_owned()),
            ]
        );

        env.append_entries(2).await;
        tracker.advance_head_offset(1);
        let mut req = env.next_append().await;
        while req.entry.as_option().is_none() {
            req = env.next_append().await;
        }
        assert_eq!(req.entry.offset, 1);
        assert_eq!(env.provider.snapshots.get(), 2);
        fc.close().await;
    });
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
            Rc::clone(&env.db),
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
fn test_follower_cursor_send_snapshot() {
    simulate(async |mut env| {
        let n = 10;
        for offset in 0..n {
            let key = format!("key-{offset}");
            let value = format!("value-{offset}");
            write(&env.db, &puts(vec![put(&key, &value)]), offset)
                .await
                .unwrap();
        }
        let entry = LogEntry {
            term: 1,
            offset: n,
            value: b"post-snapshot".to_vec(),
            timestamp: n as u64,
            ..LogEntry::default()
        };
        env.wal.append_async(&entry, Some(7)).await.unwrap();
        env.wal.sync().await.unwrap();
        let tracker = Rc::new(QuorumAckTracker::new(3, n, n - 1));

        let fc = env.cursor(&tracker, INVALID_OFFSET, false);
        let chunks = env.next_snapshot().await;
        assert!(chunks.iter().all(|chunk| chunk.term == 1));
        assert!(
            chunks
                .iter()
                .any(|chunk| chunk.name == b"oxia-key-encoding-format")
        );
        env.snapshot_responses
            .send(Ok(SnapshotResponse {
                ack_offset: n - 1,
                ..SnapshotResponse::default()
            }))
            .unwrap();

        let first = env.next_append().await;
        assert_eq!(first.previous_entry_crc, Some(7));
        assert_eq!(first.entry.offset, n);
        assert_eq!(fc.ack_offset(), n - 1);
        fc.close().await;
        assert!(env.snapshot_files().await.is_empty());
    });
}

/// The cursor of a follower, and that of an observer, record the snapshots
/// that they send under their own names: those started, failed and completed,
/// the bytes sent and the time of the transfers. Not in the Go tests.
#[test]
fn test_follower_cursor_records_its_snapshots() {
    for observer in [false, true] {
        simulate(async |mut env| {
            write(&env.db, &puts(vec![put("key", "value")]), 0)
                .await
                .unwrap();
            let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
            let follower = format!("snapshot-metrics-{observer}");
            let fc = if observer {
                FollowerCursor::new_observer(
                    &env.runtime,
                    &follower,
                    1,
                    NAMESPACE,
                    SHARD,
                    Rc::clone(&env.provider),
                    &tracker,
                    Rc::clone(&env.wal),
                    Rc::clone(&env.db),
                    INVALID_OFFSET,
                    None,
                    None,
                )
            } else {
                env.cursor_of(&follower, &tracker, INVALID_OFFSET)
            };
            env.next_snapshot().await;
            let failure = Status::new(Code::Unavailable, "unavailable");
            env.snapshot_responses.send(Err(failure)).unwrap();
            env.next_snapshot().await;
            env.snapshot_responses
                .send(Ok(SnapshotResponse {
                    ack_offset: 0,
                    ..SnapshotResponse::default()
                }))
                .unwrap();
            env.eventually(|| fc.ack_offset() == 0).await;

            let prefix = if observer {
                "oxia_server_observer_snapshots"
            } else {
                "oxia_server_snapshots"
            };
            let follower_label = format!("follower=\"{follower}\"");
            let labels = [follower_label.as_str(), "namespace=\"default\""];
            let value = |suffix| metric(&format!("{prefix}_{suffix}"), &labels);
            assert_eq!(value("started_count_total"), Some(2.0));
            assert_eq!(value("failed_count_total"), Some(1.0));
            assert_eq!(value("completed_count_total"), Some(1.0));
            assert_eq!(value("transfer_time_milliseconds_count"), Some(1.0));
            assert!(value("sent_bytes_total").unwrap() > 0.0);
            fc.close().await;
        });
    }
}

/// Closing the cursor while it sends a snapshot ends the send, and removes
/// the files of the snapshot before the close returns.
#[test]
fn test_follower_cursor_close_waits_for_in_flight_snapshot() {
    simulate(async |env| {
        write(&env.db, &puts(vec![put("key", "value")]), 0)
            .await
            .unwrap();
        env.provider.block_snapshot.set(true);
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));

        let fc = env.cursor(&tracker, INVALID_OFFSET, false);
        env.eventually(|| env.provider.snapshot_sends.get() == 1)
            .await;
        assert!(!env.snapshot_files().await.is_empty());
        fc.close().await;
        assert!(env.snapshot_files().await.is_empty());
        assert_eq!(env.provider.open.get(), 0);
    });
}

#[test]
fn test_follower_cursor_sends_snapshot_to_a_follower_behind_the_wal() {
    simulate(async |mut env| {
        let n = 10;
        let entry = LogEntry {
            term: 1,
            offset: n,
            value: b"v".to_vec(),
            ..LogEntry::default()
        };
        env.wal.append_async(&entry, Some(1)).await.unwrap();
        env.wal.sync().await.unwrap();
        let tracker = Rc::new(QuorumAckTracker::new(3, n, n - 1));

        let fc = env.cursor(&tracker, n - 5, false);
        let chunks = env.next_snapshot().await;
        assert_eq!(chunks[0].term, 1);
        env.snapshot_responses
            .send(Ok(SnapshotResponse {
                ack_offset: n - 1,
                ..SnapshotResponse::default()
            }))
            .unwrap();
        assert_eq!(env.next_append().await.entry.offset, n);
        fc.close().await;
    });
}

/// The cursor retries a snapshot that it fails to take, or to read.
#[test]
fn test_follower_cursor_retries_the_snapshot_when_it_cant_be_read() {
    for fail_read in [false, true] {
        simulate(async |mut env| {
            write(&env.db, &puts(vec![put("a", "a")]), 0).await.unwrap();
            env.db.flush().await.unwrap();
            if fail_read {
                // The first operation after a snapshot is taken is the open of
                // its first file
                let before = env.fs.ops();
                let snapshot = env.db.snapshot().await.unwrap();
                let ops = env.fs.ops() - before;
                snapshot.close().await.unwrap();
                env.fs.fail_at(ops + 1);
            } else {
                for n in 1..=3 {
                    let path = format!("data/snapshots/shard-{SHARD}/snapshot-{n}/a");
                    env.fs
                        .create(Path::new(&path))
                        .await
                        .unwrap()
                        .close()
                        .await
                        .unwrap();
                }
            }
            let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));

            let fc = env.cursor(&tracker, INVALID_OFFSET, false);
            env.eventually(|| env.provider.snapshots.get() >= 2).await;
            assert_eq!(fc.ack_offset(), INVALID_OFFSET);
            fc.close().await;
            let first = env.snapshot_events.try_recv();
            assert!(fail_read || first.is_err(), "a chunk was sent: {first:?}");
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

/// A cursor that advertises the commit offset, woken by an entry while the
/// commit offset stays, sends the entry.
#[test]
fn test_follower_cursor_advertising_sends_the_entry_that_woke_it() {
    simulate(async |mut env| {
        env.append_entries(1).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        let fc = env.cursor(&tracker, 0, true);
        env.eventually(|| env.provider.streams.get() == 1).await;
        env.runtime.sleep(Duration::from_millis(100)).await;

        env.append_entries(2).await;
        tracker.advance_head_offset(1);
        let mut req = env.next_append().await;
        while req.entry.offset != 1 {
            req = env.next_append().await;
        }
        assert_eq!(req.commit_offset, 0);
        fc.close().await;
    });
}

/// The acks of a stream that fails: the cursor opens another, whether it
/// warns of the failure or, for one that ends the call, not.
#[test]
fn test_follower_cursor_opens_another_stream_when_the_acks_fail() {
    for code in [Code::Internal, Code::Unavailable] {
        simulate(async |env| {
            env.append_entries(1).await;
            let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
            let fc = env.cursor(&tracker, 0, false);
            env.eventually(|| env.provider.streams.get() == 1).await;

            env.acks.send(Err(Status::new(code, "injected"))).unwrap();
            env.eventually(|| env.provider.streams.get() == 2).await;
            fc.close().await;
        });
    }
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

type SnapshotResponses = mpsc::UnboundedReceiver<Result<SnapshotResponse, Status>>;

/// What a follower gets of a snapshot: its chunks, then its end.
#[derive(Debug)]
enum SnapshotEvent {
    Chunk(SnapshotChunk),
    End,
}

struct Env {
    runtime: Runtime,
    fs: SimFs,
    wal: Rc<Wal<SimFs>>,
    db: Rc<Db<SimFs>>,
    provider: Rc<FakeProvider>,
    appends: mpsc::UnboundedReceiver<Append>,
    acks: mpsc::UnboundedSender<Result<Option<Ack>, Status>>,
    snapshot_events: mpsc::UnboundedReceiver<SnapshotEvent>,
    snapshot_responses: mpsc::UnboundedSender<Result<SnapshotResponse, Status>>,
}

impl Env {
    fn cursor_of(
        &self,
        follower: &str,
        tracker: &Rc<QuorumAckTracker>,
        ack_offset: i64,
    ) -> FollowerCursor {
        FollowerCursor::new(
            &self.runtime,
            follower,
            1,
            NAMESPACE,
            SHARD,
            Rc::clone(&self.provider),
            tracker,
            Rc::clone(&self.wal),
            Rc::clone(&self.db),
            ack_offset,
            false,
        )
        .unwrap()
    }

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
            Rc::clone(&self.db),
            ack_offset,
            advertise,
        )
        .unwrap()
    }

    fn observer(&self, tracker: &Rc<QuorumAckTracker>, ack_offset: i64) -> FollowerCursor {
        let range = Int32HashRange {
            min_hash_inclusive: 0,
            max_hash_inclusive: 100,
            ..Int32HashRange::default()
        };
        FollowerCursor::new_observer(
            &self.runtime,
            "f1",
            1,
            NAMESPACE,
            SHARD,
            Rc::clone(&self.provider),
            tracker,
            Rc::clone(&self.wal),
            Rc::clone(&self.db),
            ack_offset,
            Some(&range),
            None,
        )
    }

    async fn next_snapshot(&mut self) -> Vec<SnapshotChunk> {
        let mut chunks = Vec::new();
        loop {
            let event = self
                .runtime
                .timeout(Duration::from_secs(10), self.snapshot_events.recv())
                .await
                .expect("the follower got no snapshot")
                .unwrap();
            match event {
                SnapshotEvent::Chunk(chunk) => chunks.push(chunk),
                SnapshotEvent::End => return chunks,
            }
        }
    }

    /// The files of the snapshots of the shard.
    async fn snapshot_files(&self) -> Vec<String> {
        let mut files = Vec::new();
        for n in 1..10 {
            let dir = format!("data/snapshots/shard-{SHARD}/snapshot-{n}");
            for entry in self.fs.list(Path::new(&dir)).await.unwrap() {
                files.push(format!("{dir}/{}", entry.name.display()));
            }
        }
        files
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
    snapshot_sends: Rc<Cell<u32>>,
    block_snapshot: Rc<Cell<bool>>,
    snapshot_events: mpsc::UnboundedSender<SnapshotEvent>,
    snapshot_responses: Rc<Mutex<SnapshotResponses>>,
    get_replicate_stream: RefCell<Box<dyn FnMut() -> Result<(), Status>>>,
    send: Rc<SendHook>,
    metadata: RefCell<Vec<(&'static str, String)>>,
    snapshot_metadata: RefCell<Vec<(&'static str, String)>>,
}

impl ReplicateStreamProvider for FakeProvider {
    type Replicate = FakeStream;
    type Snapshot = FakeSnapshot;

    async fn get_replicate_stream(
        &self,
        follower: &str,
        namespace: &str,
        shard: i64,
        term: i64,
        metadata: &[(&'static str, String)],
    ) -> Result<FakeStream, Status> {
        assert!(follower == "f1" || follower.starts_with("snapshot-metrics-"));
        assert_eq!((namespace, shard, term), (NAMESPACE, SHARD, 1));
        *self.metadata.borrow_mut() = metadata.to_vec();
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
        follower: &str,
        namespace: &str,
        shard: i64,
        term: i64,
        metadata: &[(&'static str, String)],
    ) -> Result<FakeSnapshot, Status> {
        assert!(follower == "f1" || follower.starts_with("snapshot-metrics-"));
        assert_eq!((namespace, shard, term), (NAMESPACE, SHARD, 1));
        *self.snapshot_metadata.borrow_mut() = metadata.to_vec();
        self.snapshots.set(self.snapshots.get() + 1);
        self.open.set(self.open.get() + 1);
        Ok(FakeSnapshot {
            events: self.snapshot_events.clone(),
            responses: Rc::clone(&self.snapshot_responses),
            sends: Rc::clone(&self.snapshot_sends),
            block: Rc::clone(&self.block_snapshot),
            open: Rc::clone(&self.open),
        })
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

struct FakeSnapshot {
    events: mpsc::UnboundedSender<SnapshotEvent>,
    responses: Rc<Mutex<SnapshotResponses>>,
    sends: Rc<Cell<u32>>,
    block: Rc<Cell<bool>>,
    open: Rc<Cell<u32>>,
}

impl SendSnapshotClient for FakeSnapshot {
    async fn send(&self, chunk: &SnapshotChunk) -> Result<(), Status> {
        self.sends.set(self.sends.get() + 1);
        if self.block.get() {
            std::future::pending::<()>().await;
        }
        let _ = self.events.send(SnapshotEvent::Chunk(chunk.clone()));
        Ok(())
    }

    async fn close_and_recv(self) -> Result<SnapshotResponse, Status> {
        let _ = self.events.send(SnapshotEvent::End);
        match self.responses.lock().await.recv().await {
            Some(response) => response,
            None => std::future::pending().await,
        }
    }
}

impl Drop for FakeSnapshot {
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
    let fs = SimFs::new();
    let factory = wal::Factory::new(
        fs.clone(),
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
    let kv_factory = kvstore::Factory::new(
        StoreEnv::new(fs.clone(), runtime.clone()),
        kvstore::FactoryOptions {
            data_dir: "data".into(),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        },
    );
    crate::tests::logged(|| {
        simulation.block_on(async {
            let wal = factory.new_wal(NAMESPACE, SHARD, NoProvider).await.unwrap();
            let db = Db::open(&kv_factory, NAMESPACE, SHARD, Some(Encoder::Hierarchical))
                .await
                .unwrap();
            let db = Rc::new(db);
            let (appends, appends_rx) = mpsc::unbounded_channel();
            let (acks, acks_rx) = mpsc::unbounded_channel();
            let (snapshot_events, snapshot_events_rx) = mpsc::unbounded_channel();
            let (snapshot_responses, snapshot_responses_rx) = mpsc::unbounded_channel();
            let provider = Rc::new(FakeProvider {
                appends,
                acks: Rc::new(Mutex::new(acks_rx)),
                streams: Cell::new(0),
                open: Rc::default(),
                snapshots: Cell::new(0),
                snapshot_sends: Rc::default(),
                block_snapshot: Rc::default(),
                snapshot_events,
                snapshot_responses: Rc::new(Mutex::new(snapshot_responses_rx)),
                get_replicate_stream: RefCell::new(Box::new(|| Ok(()))),
                send: Rc::new(RefCell::new(Box::new(|_| Ok(())))),
                metadata: RefCell::default(),
                snapshot_metadata: RefCell::default(),
            });
            test(Env {
                runtime: runtime.clone(),
                fs,
                wal: Rc::clone(&wal),
                db: Rc::clone(&db),
                provider,
                appends: appends_rx,
                acks,
                snapshot_events: snapshot_events_rx,
                snapshot_responses,
            })
            .await;
            wal.close().await.unwrap();
            Rc::into_inner(db).unwrap().close().await.unwrap();
        })
    });
}
