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

use oxia_ds_db::{Database, DatabaseReader, INVALID_OFFSET};
use std::cell::Cell;

use oxia_error::{Code, ProtocolError, Status};
use oxia_proto::replication::LogEntry;

use std::path::Path;

use oxia_proto::replication::SnapshotResponse;
use roble::Disk;
use roble::Fs;

use super::fixtures::*;
use oxia_ds_db::kvstore::tests::metric;
use oxia_ds_db::tests::{put, puts};

#[compio::test]
async fn test_follower_cursor_send_snapshot() {
    let n = 10;
    let writes = (0..n).map(|i| puts(vec![put(format!("key-{i}"), format!("value-{i}"))]));
    let writes: Vec<_> = writes.collect();
    simulate_after(&writes, async |mut env| {
        let entry = LogEntry {
            term: 1,
            offset: n,
            value: b"post-snapshot".to_vec(),
            timestamp: n as u64,
            ..LogEntry::default()
        };
        env.append_first(&entry, 7).await;
        let votes = env.votes(3, n, n - 1);

        let fc = env.follower(&votes, INVALID_OFFSET, false);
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
    })
    .await;
}

#[compio::test]
async fn test_follower_cursor_close_waits_for_in_flight_snapshot() {
    let written = [puts(vec![put("key", "value")])];
    simulate_after(&written, async |env| {
        env.start_after(0).await;
        env.provider.block_snapshot.set(true);
        let votes = env.votes(3, 0, 0);

        let fc = env.follower(&votes, INVALID_OFFSET, false);
        env.eventually(|| env.provider.snapshot_sends.get() == 1)
            .await;
        assert!(!env.snapshot_files().await.is_empty());
        fc.close().await;
        assert!(env.snapshot_files().await.is_empty());
        assert_eq!(env.provider.open.get(), 0);
    })
    .await;
}

#[compio::test]
async fn test_follower_cursor_sends_snapshot_to_a_follower_behind_the_wal() {
    simulate(async |mut env| {
        let n = 10;
        let entry = LogEntry {
            term: 1,
            offset: n,
            value: b"v".to_vec(),
            ..LogEntry::default()
        };
        env.append_first(&entry, 1).await;
        let votes = env.votes(3, n, n - 1);

        let fc = env.follower(&votes, n - 5, false);
        let chunks = env.next_snapshot().await;
        assert_eq!(chunks[0].term, 1);
        env.provider.respond_snapshot(Ok(SnapshotResponse {
            ack_offset: n - 1,
            ..SnapshotResponse::default()
        }));
        assert_eq!(env.next_append().await.entry.offset, n);
        fc.close().await;
    })
    .await;
}

/// Not in the Go tests.
#[compio::test]
async fn test_follower_cursor_sends_the_needed_snapshot_before_any_entry() {
    simulate(async |mut env| {
        env.append_entries(2).await;
        let votes = env.votes(3, 1, 0);

        let fc = env.follower_needing_snapshot(&votes);
        env.next_snapshot().await;
        let failure = Status::new(Code::Unavailable, "unavailable");
        env.provider.respond_snapshot(Err(failure));
        // Sent again rather than the entries, though the log has them all
        env.next_snapshot().await;
        env.provider.respond_snapshot(Ok(SnapshotResponse {
            ack_offset: 0,
            ..SnapshotResponse::default()
        }));
        assert_eq!(env.next_append().await.entry.offset, 1);
        assert_eq!(env.provider.snapshots.borrow().len(), 2);
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_cursor_retries_the_snapshot_when_it_cant_be_read() {
    for fail_read in [false, true] {
        let written = [puts(vec![put("a", "a")])];
        simulate_after(&written, async |env| {
            env.start_after(0).await;
            if fail_read {
                let before = env.fs.ops();
                let snapshot = env.db.reader().snapshot().await.unwrap();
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
            let votes = env.votes(3, 0, 0);

            let fc = env.follower(&votes, INVALID_OFFSET, false);
            env.eventually(|| env.provider.snapshots.borrow().len() >= 2)
                .await;
            assert_eq!(fc.ack_offset(), INVALID_OFFSET);
            fc.close().await;
            let first = env.provider.try_snapshot_event();
            assert!(fail_read || first.is_none(), "a chunk was sent: {first:?}");
        })
        .await;
    }
}

/// Not in the Go tests.
#[compio::test]
async fn test_follower_cursor_records_its_snapshots() {
    for observer in [false, true] {
        let written = [puts(vec![put("key", "value")])];
        simulate_after(&written, async |mut env| {
            let entry = LogEntry {
                term: 1,
                offset: 1,
                value: b"post-snapshot".to_vec(),
                ..LogEntry::default()
            };
            env.append_first(&entry, 0).await;
            let votes = env.votes(3, 1, 0);
            let follower = format!("snapshot-metrics-{observer}");
            let fc = if observer {
                env.observer_named(&follower, INVALID_OFFSET, None)
            } else {
                env.follower_named(&follower, &votes, INVALID_OFFSET, false)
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
        })
        .await;
    }
}

/// A member that lost its files gets a snapshot that can be older than its last ack: the
/// leader sends the entries after the snapshot, and no longer counts the member for those
/// that it lost. Not in the Go tests.
#[compio::test]
async fn test_follower_cursor_sends_the_entries_after_a_snapshot_older_than_an_ack() {
    simulate(async |mut env| {
        env.append_entries(4).await;
        let votes = env.votes(5, 3, 0);
        let fc = env.follower(&votes, 0, false);
        for offset in 1..4 {
            assert_eq!(env.next_append().await.entry.offset, offset);
        }
        env.ack(3);
        env.eventually(|| votes.members_with(3) == 2).await;

        let lost = Cell::new(true);
        *env.provider.get_replicate_stream.borrow_mut() = Box::new(move |_| {
            if lost.replace(false) {
                return Err(ProtocolError::NodeIsNotMember.into());
            }
            Ok(())
        });
        let restarted = Status::new(Code::Unavailable, "restarted");
        env.provider.reply("f1", Err(restarted));
        env.next_snapshot().await;
        assert_eq!(votes.members_with(0), 1);
        env.provider.respond_snapshot(Ok(SnapshotResponse {
            ack_offset: 1,
            ..SnapshotResponse::default()
        }));

        assert_eq!(env.next_append().await.entry.offset, 2);
        assert_eq!((votes.members_with(1), votes.members_with(2)), (2, 1));
        fc.close().await;
    })
    .await;
}
