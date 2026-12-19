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
use oxia_common::failpoint;
use oxia_common::metric::new_sync_gauge;
use oxia_proto::replication::{SnapshotChunk, SnapshotResponse};
use oxia_runtime::Simulation;
use roble::Disk;
use roble::sim::SimFs;

use super::*;
use crate::db::kvstore::tests::metric;
use crate::db::kvstore::{self, StoreEnv};
use crate::db::tests::{Logs, put, puts, write};
use crate::rpc::rpc_provider::tests::{FakeReplicationRpc, SnapshotEvent};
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
        let first = env.next_append().await;
        assert_eq!(first.entry.offset, n);
        assert_eq!(first.previous_entry_crc, Some(1));
        assert_eq!(
            env.provider.snapshots.borrow().len(),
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
        assert_eq!(env.provider.snapshots.borrow().len(), 0);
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
fn test_follower_cursor_ends_when_the_tracker_closes() {
    simulate(async |env| {
        env.append_entries(1).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));

        let fc = env.cursor(&tracker, 0, false);
        env.eventually(|| env.provider.streams.borrow().len() == 1)
            .await;
        tracker.close();
        env.eventually(|| env.provider.open.get() == 0).await;
        assert_eq!(env.provider.streams.borrow().len(), 1);
        fc.close().await;
    });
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
            env.provider.streams.borrow().last().unwrap().metadata,
            vec![
                (METADATA_SPLIT_HASH_RANGE_MIN, "0".to_owned()),
                (METADATA_SPLIT_HASH_RANGE_MAX, "100".to_owned()),
            ]
        );
        let call = env.provider.streams.borrow().last().cloned().unwrap();
        assert_eq!(
            (
                call.follower.as_str(),
                call.namespace.as_str(),
                call.shard,
                call.term
            ),
            ("f1", NAMESPACE, SHARD, 1)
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
            env.provider.snapshots.borrow().len(),
            0,
            "snapshot sent before the first commit"
        );
        assert!(
            env.provider.appends("f1").is_empty(),
            "entries sent before the first commit"
        );

        tracker.advance_head_offset(0);
        regular.ack(0);

        // The first snapshot is taken before the database applies entry 0
        for ack_offset in [INVALID_OFFSET, 0] {
            let chunks = env.next_snapshot().await;
            assert!(chunks.iter().all(|chunk| chunk.term == 1));
            env.provider.respond_snapshot(Ok(SnapshotResponse {
                ack_offset,
                ..SnapshotResponse::default()
            }));
        }
        assert_eq!(
            env.provider.snapshots.borrow().last().unwrap().metadata,
            vec![
                (METADATA_SPLIT_HASH_RANGE_MIN, "0".to_owned()),
                (METADATA_SPLIT_HASH_RANGE_MAX, "100".to_owned()),
            ]
        );
        let call = env.provider.snapshots.borrow().last().cloned().unwrap();
        assert_eq!(
            (
                call.follower.as_str(),
                call.namespace.as_str(),
                call.shard,
                call.term
            ),
            ("f1", NAMESPACE, SHARD, 1)
        );

        env.append_entries(2).await;
        tracker.advance_head_offset(1);
        let mut req = env.next_append().await;
        while req.entry.as_option().is_none() {
            req = env.next_append().await;
        }
        assert_eq!(req.entry.offset, 1);
        assert_eq!(env.provider.snapshots.borrow().len(), 2);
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
        env.provider.respond_snapshot(Ok(SnapshotResponse {
            ack_offset: n - 1,
            ..SnapshotResponse::default()
        }));

        let first = env.next_append().await;
        assert_eq!(first.previous_entry_crc, Some(7));
        assert_eq!(first.entry.offset, n);
        assert_eq!(fc.ack_offset(), n - 1);
        fc.close().await;
        assert!(env.snapshot_files().await.is_empty());
    });
}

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
        env.provider.respond_snapshot(Ok(SnapshotResponse {
            ack_offset: n - 1,
            ..SnapshotResponse::default()
        }));
        assert_eq!(env.next_append().await.entry.offset, n);
        fc.close().await;
    });
}

#[test]
fn test_follower_cursor_retries_the_snapshot_when_it_cant_be_read() {
    for fail_read in [false, true] {
        simulate(async |env| {
            write(&env.db, &puts(vec![put("a", "a")]), 0).await.unwrap();
            env.db.flush().await.unwrap();
            if fail_read {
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
            env.eventually(|| env.provider.snapshots.borrow().len() >= 2)
                .await;
            assert_eq!(fc.ack_offset(), INVALID_OFFSET);
            fc.close().await;
            let first = env.provider.try_snapshot_event();
            assert!(fail_read || first.is_none(), "a chunk was sent: {first:?}");
        });
    }
}

#[test]
fn test_follower_cursor_restarts_when_the_follower_is_not_a_member() {
    simulate(async |mut env| {
        env.append_entries(2).await;
        let not_member = Cell::new(true);
        *env.provider.get_replicate_stream.borrow_mut() = Box::new(move |_| {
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
        None,
        Some(Status::new(Code::Unknown, "injected")),
        Some(Status::new(Code::Canceled, "canceled")),
    ] {
        simulate(async |mut env| {
            env.append_entries(1).await;
            if let Some(error) = error.clone() {
                let fail_send = Cell::new(Some(error));
                *env.provider.send.borrow_mut() =
                    Box::new(move |_| fail_send.take().map_or(Ok(()), Err));
            } else {
                env.reopen_wal().await;
                env.fs.fail_at(1);
            }
            let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));

            let fc = env.cursor(&tracker, INVALID_OFFSET, false);
            assert_eq!(env.next_append().await.entry.offset, 0);
            assert_eq!(env.provider.streams.borrow().len(), 2);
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
        assert_eq!(env.provider.streams.borrow().len(), 2);
        fc.close().await;
    });
}

#[test]
fn test_follower_cursor_holds_back_the_commit_advertisement() {
    let delay = Duration::from_millis(500);
    simulate(async |mut env| {
        let _hold_back = HoldBack::enable(delay);
        env.append_entries(2).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        let mut regular = tracker.new_cursor_acker(0).unwrap();

        let fc = env.cursor(&tracker, 0, true);
        assert_eq!(env.next_append().await.entry.offset, 1);

        let advanced = env.runtime.now();
        tracker.advance_head_offset(1);
        regular.ack(1);
        let req = env.next_append().await;
        assert!(req.entry.as_option().is_none());
        assert_eq!(req.commit_offset, 1);
        assert!(env.runtime.now() - advanced >= delay);
        fc.close().await;
    });
}

#[test]
fn test_follower_cursor_sends_the_held_back_commit_offset_with_a_new_entry() {
    simulate(async |mut env| {
        let _hold_back = HoldBack::enable(Duration::from_secs(3600));
        env.append_entries(2).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        let mut regular = tracker.new_cursor_acker(0).unwrap();

        let fc = env.cursor(&tracker, 0, true);
        assert_eq!(env.next_append().await.entry.offset, 1);

        tracker.advance_head_offset(1);
        regular.ack(1);
        env.append_entries(3).await;
        tracker.advance_head_offset(2);
        let req = env.next_append().await;
        assert_eq!(req.entry.offset, 2);
        assert_eq!(req.commit_offset, 1);

        regular.ack(2);
        assert_eq!(tracker.commit_offset(), 2);
        env.no_append().await;
        env.runtime
            .timeout(Duration::from_secs(10), fc.close())
            .await
            .expect("the cursor didn't close");
    });
}

#[test]
fn test_follower_cursor_ends_when_the_tracker_closes_while_holding_back() {
    simulate(async |mut env| {
        let _hold_back = HoldBack::enable(Duration::from_secs(3600));
        env.append_entries(2).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        let mut regular = tracker.new_cursor_acker(0).unwrap();

        let fc = env.cursor(&tracker, 0, true);
        assert_eq!(env.next_append().await.entry.offset, 1);
        tracker.advance_head_offset(1);
        regular.ack(1);
        env.runtime.sleep(Duration::from_millis(100)).await;

        tracker.close();
        env.eventually(|| env.provider.open.get() == 0).await;
        env.no_append().await;
        assert_eq!(env.provider.streams.borrow().len(), 1);
        fc.close().await;
    });
}

#[test]
fn test_follower_cursor_keeps_streaming_when_the_acks_end() {
    simulate(async |mut env| {
        env.append_entries(1).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        env.provider.reply("f1", Ok(None));

        let fc = env.cursor(&tracker, 0, false);
        env.eventually(|| env.provider.streams.borrow().len() == 1)
            .await;
        env.runtime.sleep(Duration::from_millis(100)).await;

        env.append_entries(2).await;
        tracker.advance_head_offset(1);
        assert_eq!(env.next_append().await.entry.offset, 1);
        assert_eq!(env.provider.streams.borrow().len(), 1);
        fc.close().await;
    });
}

#[test]
fn test_follower_cursor_advertising_sends_the_entry_that_woke_it() {
    simulate(async |mut env| {
        env.append_entries(1).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
        let fc = env.cursor(&tracker, 0, true);
        env.eventually(|| env.provider.streams.borrow().len() == 1)
            .await;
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

#[test]
fn test_follower_cursor_opens_another_stream_when_the_acks_fail() {
    for code in [Code::Internal, Code::Unavailable] {
        simulate(async |env| {
            env.append_entries(1).await;
            let tracker = Rc::new(QuorumAckTracker::new(3, 0, 0));
            let fc = env.cursor(&tracker, 0, false);
            env.eventually(|| env.provider.streams.borrow().len() == 1)
                .await;

            env.provider.reply("f1", Err(Status::new(code, "injected")));
            env.eventually(|| env.provider.streams.borrow().len() == 2)
                .await;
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
        env.eventually(|| env.provider.streams.borrow().len() == 1)
            .await;
        fc.close().await;
        assert_eq!(env.provider.open.get(), 0);
        env.no_append().await;
    });
}

/// Not in the Go tests.
#[test]
fn test_follower_cursor_records_its_snapshots() {
    for observer in [false, true] {
        simulate(async |mut env| {
            write(&env.db, &puts(vec![put("key", "value")]), 0)
                .await
                .unwrap();
            let entry = LogEntry {
                term: 1,
                offset: 1,
                value: b"post-snapshot".to_vec(),
                ..LogEntry::default()
            };
            env.wal.append(&entry).await.unwrap();
            let tracker = Rc::new(QuorumAckTracker::new(3, 1, 0));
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
                FollowerCursor::new(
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
                    false,
                )
                .unwrap()
            };
            env.next_snapshot().await;
            let failure = Status::new(Code::Unavailable, "unavailable");
            env.provider.respond_snapshot(Err(failure));
            env.next_snapshot().await;
            env.provider.respond_snapshot(Ok(SnapshotResponse {
                ack_offset: 0,
                ..SnapshotResponse::default()
            }));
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
            assert_eq!(value("transfer_time_seconds_count"), Some(1.0));
            assert!(value("sent_bytes_total").unwrap() > 0.0);
            fc.close().await;
        });
    }
}

/// Not in the Go tests.
#[test]
fn test_follower_cursor_reports_its_ack_offset() {
    simulate(async |mut env| {
        env.append_entries(1).await;
        let tracker = Rc::new(QuorumAckTracker::new(3, 0, INVALID_OFFSET));
        let labels = [KeyValue::new("follower", "ack-offset-gauge")];
        let gauge = || {
            metric(
                "test_follower_cursor_ack_offset_count",
                &["follower=\"ack-offset-gauge\""],
            )
        };

        let fc = env.cursor(&tracker, INVALID_OFFSET, false);
        fc.report_ack_offset(new_sync_gauge(
            "test_follower_cursor_ack_offset_count",
            "",
            Unit::NONE,
            &labels,
        ));
        assert_eq!(gauge(), Some(INVALID_OFFSET as f64));
        env.next_append().await;
        env.ack(0);
        env.eventually(|| fc.ack_offset() == 0).await;
        assert_eq!(gauge(), Some(0.0));
        fc.close().await;
        assert_eq!(gauge(), None);
    });
}

struct Env {
    runtime: Runtime,
    fs: SimFs,
    wal_factory: Rc<wal::Factory<SimFs>>,
    wal: Rc<Wal<SimFs>>,
    db: Rc<Db<SimFs>>,
    provider: Rc<FakeReplicationRpc>,
    appended: usize,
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
                .timeout(Duration::from_secs(10), self.provider.snapshot_event())
                .await
                .expect("the follower got no snapshot");
            match event {
                SnapshotEvent::Chunk(chunk) => chunks.push(chunk),
                SnapshotEvent::End => return chunks,
            }
        }
    }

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

    async fn reopen_wal(&mut self) {
        self.wal.close().await.unwrap();
        self.wal = self
            .wal_factory
            .new_wal(NAMESPACE, SHARD, NoProvider)
            .await
            .unwrap();
    }

    async fn next_append(&mut self) -> Append {
        let append = self
            .runtime
            .timeout(
                Duration::from_secs(10),
                self.provider.append("f1", self.appended),
            )
            .await
            .expect("the follower got no append");
        self.appended += 1;
        append
    }

    async fn no_append(&mut self) {
        self.runtime.sleep(Duration::from_millis(100)).await;
        let appends = self.provider.appends("f1");
        let unexpected = appends.get(self.appended);
        assert!(unexpected.is_none(), "unexpected append: {unexpected:?}");
    }

    fn ack(&self, offset: i64) {
        self.provider.ack("f1", offset);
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
    let factory = Rc::new(wal::Factory::new(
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
    ));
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
            let provider = Rc::new(FakeReplicationRpc::default());
            provider.manual_acks.set(true);
            *provider.send_snapshot.borrow_mut() = Box::new(|_| Ok(()));
            test(Env {
                runtime: runtime.clone(),
                fs,
                wal_factory: Rc::clone(&factory),
                wal: Rc::clone(&wal),
                db: Rc::clone(&db),
                provider,
                appended: 0,
            })
            .await;
            wal.close().await.unwrap();
            Rc::into_inner(db).unwrap().close().await.unwrap();
        })
    });
}

struct HoldBack;

impl HoldBack {
    fn enable(delay: Duration) -> Self {
        failpoint::enable(HOLD_BACK_COMMIT_ADVERTISEMENT, delay);
        HoldBack
    }
}

impl Drop for HoldBack {
    fn drop(&mut self) {
        failpoint::disable(HOLD_BACK_COMMIT_ADVERTISEMENT);
    }
}
