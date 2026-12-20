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

use crate::controller::lead::quorum_ack_tracker::QuorumAckTracker;
use crate::wal::INVALID_OFFSET;
use oxia_common::rpc::grpc::Code;
use oxia_common::rpc::grpc::Status;
use oxia_proto::replication::LogEntry;
use std::rc::Rc;

use std::path::Path;

use oxia_proto::replication::SnapshotResponse;
use roble::Disk;
use roble::Fs;

use super::fixtures::*;
use crate::db::kvstore::tests::metric;
use crate::db::tests::{put, puts, write};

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

/// Not in the Go tests.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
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
