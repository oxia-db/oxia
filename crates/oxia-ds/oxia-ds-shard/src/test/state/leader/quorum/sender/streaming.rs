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

use oxia_ds_db::INVALID_OFFSET;
use oxia_error::Code;
use oxia_error::ProtocolError;
use oxia_error::Status;
use oxia_proto::replication::LogEntry;
use oxia_rpc::headers::METADATA_SPLIT_HASH_RANGE_MAX;
use oxia_rpc::headers::METADATA_SPLIT_HASH_RANGE_MIN;
use std::cell::Cell;

use std::time::Duration;

use oxia_proto::replication::SnapshotResponse;

use super::fixtures::*;
use oxia_ds_db::tests::{CapturedLogs, Logs};

#[compio::test]
async fn test_follower_cursor() {
    simulate(async |mut env| {
        let votes = env.votes(3, INVALID_OFFSET, INVALID_OFFSET);
        env.append_entries(1).await;

        let fc = env.follower(&votes, INVALID_OFFSET, false);
        assert_eq!(fc.ack_offset(), INVALID_OFFSET);

        let req = env.next_append().await;
        assert_eq!(req.term, 1);
        assert_eq!(req.entry.offset, 0);
        assert_eq!(req.commit_offset, INVALID_OFFSET);
        assert_eq!(fc.ack_offset(), INVALID_OFFSET);

        votes.lead(0);
        assert_eq!(fc.ack_offset(), INVALID_OFFSET);

        env.ack(0);
        env.eventually(|| fc.ack_offset() == 0).await;
        assert_eq!(env.commit_offset(), 0);

        env.append_entries(2).await;
        assert_eq!(fc.ack_offset(), 0);

        votes.lead(1);
        let req = env.next_append().await;
        assert_eq!(fc.ack_offset(), 0);
        assert_eq!(req.term, 1);
        assert_eq!(req.entry.term, 1);
        assert_eq!(req.entry.offset, 1);
        assert_eq!(req.commit_offset, 0);

        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_cursor_stream_to_follower_right_before_wal_start() {
    simulate(async |mut env| {
        let n = 10;
        let entry = LogEntry {
            term: 1,
            offset: n,
            value: b"after-snapshot".to_vec(),
            timestamp: n as u64,
            ..LogEntry::default()
        };
        env.append_first(&entry, 1).await;
        let votes = env.votes(3, n, n - 1);

        let fc = env.follower(&votes, n - 1, false);
        let first = env.next_append().await;
        assert_eq!(first.entry.offset, n);
        assert_eq!(first.previous_entry_crc, Some(1));
        assert_eq!(
            env.provider.snapshots.borrow().len(),
            0,
            "the follower got a snapshot"
        );
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_cursor_stream_to_empty_follower_when_wal_complete() {
    simulate(async |mut env| {
        let n = 10;
        env.append_entries(n).await;
        let votes = env.votes(3, n - 1, n - 1);

        let fc = env.follower(&votes, INVALID_OFFSET, false);
        for offset in 0..n {
            let req = env.next_append().await;
            assert_eq!(req.term, 1);
            assert_eq!(req.entry.offset, offset);
        }
        assert_eq!(env.provider.snapshots.borrow().len(), 0);
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_cursor_advertises_commit_offset_at_head_when_the_term_pins_it() {
    for advertise in [true, false] {
        simulate(async |mut env| {
            let votes = env.votes(3, 0, 0);
            env.append_entries(2).await;
            let regular = votes.voter(0);

            let fc = env.follower(&votes, 0, advertise);
            let req = env.next_append().await;
            assert_eq!(req.entry.offset, 1);
            assert_eq!(req.commit_offset, 0);

            votes.lead(1);
            regular.ack(1);
            assert_eq!(env.commit_offset(), 1);

            if advertise {
                let req = env.next_append().await;
                assert!(req.entry.as_option().is_none());
                assert_eq!(req.commit_offset, 1);
            } else {
                env.no_append().await;
            }
            fc.close().await;
        })
        .await;
    }
}

#[compio::test]
async fn test_observer_follower_cursor_advertises_commit_offset_at_head() {
    simulate(async |mut env| {
        let votes = env.votes(3, 0, 0);
        env.append_entries(2).await;
        let regular = votes.voter(0);

        let fc = env.observer(0);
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

        votes.lead(1);
        regular.ack(1);
        assert_eq!(env.commit_offset(), 1);

        let req = env.next_append().await;
        assert!(req.entry.as_option().is_none());
        assert_eq!(req.commit_offset, 1);
        assert_eq!(req.term, 1);

        env.no_append().await;
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_observer_follower_cursor_seeds_child_with_an_entry() {
    simulate(async |mut env| {
        let votes = env.votes(3, INVALID_OFFSET, INVALID_OFFSET);
        env.append_entries(1).await;
        let regular = votes.voter(INVALID_OFFSET);

        let fc = env.observer(INVALID_OFFSET);
        oxia_rt::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            env.provider.snapshots.borrow().len(),
            0,
            "snapshot sent before the first commit"
        );
        assert!(
            env.provider.appends("f1").is_empty(),
            "entries sent before the first commit"
        );

        votes.lead(0);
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
        votes.lead(1);
        let mut req = env.next_append().await;
        while req.entry.as_option().is_none() {
            req = env.next_append().await;
        }
        assert_eq!(req.entry.offset, 1);
        assert_eq!(env.provider.snapshots.borrow().len(), 2);
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_cursor_restarts_when_the_follower_is_not_a_member() {
    simulate(async |mut env| {
        env.append_entries(2).await;
        let not_member = Cell::new(true);
        *env.provider.get_replicate_stream.borrow_mut() = Box::new(move |_| {
            if not_member.replace(false) {
                return Err(ProtocolError::NodeIsNotMember.into());
            }
            Ok(())
        });
        let votes = env.votes(3, 1, 0);

        let fc = env.follower(&votes, 0, false);
        // The follower lost its files: it takes nothing but a snapshot
        env.next_snapshot().await;
        assert_eq!(fc.ack_offset(), INVALID_OFFSET);
        env.provider.respond_snapshot(Ok(SnapshotResponse {
            ack_offset: 0,
            ..SnapshotResponse::default()
        }));
        assert_eq!(env.next_append().await.entry.offset, 1);
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_cursor_retries_the_entries_when_they_cant_be_streamed() {
    for error in [
        Status::new(Code::Unknown, "injected"),
        Status::new(Code::Cancelled, "canceled"),
    ] {
        simulate(async |mut env| {
            env.append_entries(1).await;
            let fail_send = Cell::new(Some(error.clone()));
            *env.provider.send.borrow_mut() =
                Box::new(move |_| fail_send.take().map_or(Ok(()), Err));
            let votes = env.votes(3, 0, 0);

            let fc = env.follower(&votes, INVALID_OFFSET, false);
            assert_eq!(env.next_append().await.entry.offset, 0);
            assert_eq!(env.provider.streams.borrow().len(), 2);
            fc.close().await;
        })
        .await;
    }
}

#[compio::test]
async fn test_follower_cursor_keeps_streaming_when_the_acks_end() {
    simulate(async |mut env| {
        env.append_entries(1).await;
        let votes = env.votes(3, 0, 0);
        env.provider.reply("f1", Ok(None));

        let fc = env.follower(&votes, 0, false);
        env.eventually(|| env.provider.streams.borrow().len() == 1)
            .await;
        oxia_rt::sleep(Duration::from_millis(100)).await;

        env.append_entries(2).await;
        votes.lead(1);
        assert_eq!(env.next_append().await.entry.offset, 1);
        assert_eq!(env.provider.streams.borrow().len(), 1);
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_cursor_opens_another_stream_when_the_acks_fail() {
    for code in [Code::Internal, Code::Unavailable] {
        simulate(async |env| {
            env.append_entries(1).await;
            let votes = env.votes(3, 0, 0);
            let fc = env.follower(&votes, 0, false);
            env.eventually(|| env.provider.streams.borrow().len() == 1)
                .await;

            env.provider.reply("f1", Err(Status::new(code, "injected")));
            env.eventually(|| env.provider.streams.borrow().len() == 2)
                .await;
            fc.close().await;
        })
        .await;
    }
}

/// An entry that doesn't decode is never sent: the leader says why, and tries again.
#[compio::test]
async fn test_follower_cursor_does_not_send_an_entry_that_does_not_decode() {
    let logs = CapturedLogs::new(tracing::Level::WARN);
    simulate(async |mut env| {
        env.wal.append(0, b"\xff").await.unwrap();
        let votes = env.votes(2, 0, INVALID_OFFSET);
        let fc = env.follower(&votes, INVALID_OFFSET, false);
        env.eventually(|| env.provider.streams.borrow().len() > 1)
            .await;
        env.no_append().await;
        fc.close().await;
    })
    .await;
    let logs = logs.lines("oxia_ds_shard::state::leader::quorum::sender");
    let message = "the entry at offset 0 of the log doesn't decode: ";
    let failed = logs.iter().find(|line| line.contains(message));
    let failed = failed.unwrap_or_else(|| panic!("{logs:#?}"));
    let pushing = "WARN oxia_ds_shard::state::leader::quorum::sender::replication_sender: Error while pushing entries";
    assert!(failed.contains(pushing), "{failed}");
}

#[compio::test]
async fn test_follower_cursor_logs_the_entries_at_debug_level() {
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .without_time()
        .with_ansi(false)
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    let _logging = tracing::subscriber::set_default(subscriber);
    simulate(async |mut env| {
        env.append_entries(1).await;
        let votes = env.votes(3, 0, 0);

        let fc = env.follower(&votes, INVALID_OFFSET, false);
        env.next_append().await;
        env.ack(0);
        env.eventually(|| fc.ack_offset() == 0).await;
        fc.close().await;
    })
    .await;
    let logs = logs.text();
    assert!(logs.contains("Sending entries to follower"), "{logs}");
    assert!(logs.contains("Received ack"), "{logs}");
}

#[compio::test]
async fn test_follower_cursor_close_cancels_the_stream() {
    simulate(async |mut env| {
        env.append_entries(1).await;
        let votes = env.votes(3, 0, 0);

        let fc = env.follower(&votes, 0, false);
        env.eventually(|| env.provider.streams.borrow().len() == 1)
            .await;
        fc.close().await;
        assert_eq!(env.provider.open.get(), 0);
        env.no_append().await;
    })
    .await;
}

/// The ack of an entry that the leader never wrote commits none of the entries that
/// exist, and a later ack of the head still does.
#[compio::test]
async fn test_follower_cursor_ignores_an_ack_beyond_the_head() {
    simulate(async |mut env| {
        let votes = env.votes(2, INVALID_OFFSET, INVALID_OFFSET);
        env.append_entries(1).await;
        votes.lead(0);
        let fc = env.follower(&votes, INVALID_OFFSET, false);
        assert_eq!(env.next_append().await.entry.offset, 0);

        env.ack(100);
        oxia_rt::sleep(Duration::from_millis(50)).await;
        assert_eq!(fc.ack_offset(), INVALID_OFFSET);
        assert_eq!(env.commit_offset(), INVALID_OFFSET);

        env.ack(0);
        env.eventually(|| fc.ack_offset() == 0).await;
        assert_eq!(env.commit_offset(), 0);
        fc.close().await;
    })
    .await;
}

/// The acks that a stream gives together with its end count: the next stream gets none of them again.
/// Not in the Go tests.
#[compio::test]
async fn the_acks_right_before_the_end_of_a_stream_count() {
    simulate(async |mut env| {
        let votes = env.votes(2, INVALID_OFFSET, INVALID_OFFSET);
        env.append_entries(2).await;
        votes.lead(1);
        let fc = env.follower(&votes, INVALID_OFFSET, false);
        env.next_append().await;
        env.next_append().await;

        env.ack(0);
        env.ack(1);
        let ended = Status::new(Code::Unavailable, "gone");
        env.provider.reply("f1", Err(ended));
        env.eventually(|| env.commit_offset() == 1).await;
        assert_eq!((fc.ack_offset(), votes.members_with(1)), (1, 2));
        fc.close().await;
    })
    .await;
}

/// The acks of an observer are no votes: they commit nothing.
#[compio::test]
async fn test_observer_follower_cursor_does_not_affect_quorum() {
    simulate(async |mut env| {
        let votes = env.votes(3, 0, 0);
        env.append_entries(2).await;
        votes.lead(1);
        let regular = votes.voter(0);
        let fc = env.observer(0);
        assert_eq!(env.next_append().await.entry.offset, 1);

        env.ack(1);
        env.eventually(|| fc.ack_offset() == 1).await;
        assert_eq!(env.commit_offset(), 0);
        regular.ack(1);
        assert_eq!(env.commit_offset(), 1);
        fc.close().await;
    })
    .await;
}
