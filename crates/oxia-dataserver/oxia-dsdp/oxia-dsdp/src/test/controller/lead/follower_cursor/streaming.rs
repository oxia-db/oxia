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

use crate::controller::lead::follower_cursor::follower_cursor::FollowerCursor;

use crate::controller::lead::quorum_ack_tracker::QuorumAckError;
use crate::controller::lead::quorum_ack_tracker::QuorumAckTracker;
use oxia_error::Code;
use oxia_error::ProtocolError;
use oxia_error::Status;
use oxia_proto::replication::LogEntry;
use oxia_rpc::grpc::METADATA_SPLIT_HASH_RANGE_MAX;
use oxia_rpc::grpc::METADATA_SPLIT_HASH_RANGE_MIN;
use oxia_wal::INVALID_OFFSET;
use std::cell::Cell;
use std::rc::Rc;

use std::time::Duration;

use oxia_proto::replication::SnapshotResponse;

use super::fixtures::*;
use oxia_db::tests::Logs;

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
fn test_follower_cursor_restarts_when_the_follower_is_not_a_member() {
    for commit_offset in [0, INVALID_OFFSET] {
        simulate(async |mut env| {
            env.append_entries(2).await;
            let not_member = Rc::new(Cell::new(true));
            let fail_stream = Cell::new(true);
            *env.provider.get_replicate_stream.borrow_mut() = Box::new({
                let not_member = Rc::clone(&not_member);
                move |_| {
                    if not_member.get() {
                        return Err(ProtocolError::NodeIsNotMember.into());
                    }
                    if fail_stream.replace(false) {
                        return Err(Status::new(Code::Unknown, "injected"));
                    }
                    Ok(())
                }
            });
            let tracker = Rc::new(QuorumAckTracker::new(3, 1, commit_offset));

            let fc = env.cursor(&tracker, 0, false);
            let chunks = env.next_snapshot().await;
            assert!(chunks.iter().all(|chunk| chunk.term == 1));
            not_member.set(false);
            env.provider.respond_snapshot(Ok(SnapshotResponse {
                ack_offset: commit_offset,
                ..SnapshotResponse::default()
            }));

            // Then it tails the log, without another snapshot when a stream
            // fails
            assert_eq!(env.next_append().await.entry.offset, commit_offset + 1);
            assert_eq!(fc.ack_offset(), commit_offset);
            assert_eq!(env.provider.streams.borrow().len(), 3);
            assert_eq!(env.provider.snapshots.borrow().len(), 1);
            fc.close().await;
        });
    }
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
