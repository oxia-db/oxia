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

use buffa::Message;
use std::time::Duration;

use oxia_proto::io::oxia::proto::v1::{ListRequest, WriteRequest};
use oxia_proto::replication::Append;

use oxia_key::compare::Encoder;

use super::fixtures::*;
use crate::Role;
use crate::error::ShardError;
use oxia_db::tests::{delete_range, list, put, puts, write_entry};
use oxia_db::{Database, INVALID_OFFSET, INVALID_TERM};

#[compio::test]
async fn test_follower() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.settled_role().await, Role::NotMember);

        let fence_res = new_term(&fc, 1).await.unwrap();
        assert_eq!(head(&fence_res), (INVALID_TERM, INVALID_OFFSET));
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 1);

        assert_eq!(truncate(&fc, 1, 0).await.unwrap(), INVALID_OFFSET);
        assert_eq!(fc.settled_role().await, Role::Follower);

        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(fc.settled_role().await, Role::Follower);
        stream
            .add_request(add_request(1, 1, &[("a", "4"), ("b", "5")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 1);
        assert_eq!(fc.settled_role().await, Role::Follower);
        assert_eq!(fc.term().await, 1);

        fc.close().await.unwrap();
        stream.join().await.unwrap_err();

        let fc = env.open().await;
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 1);
        new_term(&fc, 2).await.unwrap();
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 2);
        assert_eq!(truncate(&fc, 2, 0).await.unwrap(), 0);
        assert_eq!(fc.settled_role().await, Role::Follower);

        let stream = env.append_entries(&fc, 2);
        for offset in 0..3 {
            stream
                .add_request(add_request(
                    2,
                    offset,
                    &[("a", "4"), ("b", "5")],
                    INVALID_OFFSET,
                ))
                .await;
            assert_eq!(stream.get_response().await, offset);
            assert_eq!(fc.settled_role().await, Role::Follower);
            assert_eq!(fc.term().await, 2);
        }

        assert_eq!(read_value(&fc, "a").await, None);
        assert_eq!(read_value(&fc, "b").await, None);

        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(ShardError::StreamEnded)));
    })
    .await;
}

#[compio::test]
async fn test_reading_up_to_commit_offset() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, INVALID_OFFSET).await.unwrap();
        assert_eq!(fc.settled_role().await, Role::Follower);

        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], INVALID_OFFSET))
            .await;
        stream
            .add_request(add_request(1, 1, &[("a", "2"), ("b", "3")], 0))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(stream.get_response().await, 1);
        env.eventually(async || fc.applied_offset().await == 0)
            .await;

        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("0"));
        assert_eq!(read_value(&fc, "b").await.as_deref(), Some("1"));

        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(ShardError::StreamEnded)));
    })
    .await;
}

#[compio::test]
async fn test_follower_advance_commit_offset_to_head() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], 10))
            .await;
        assert_eq!(stream.get_response().await, 0);
        env.eventually(async || fc.applied_offset().await == 0)
            .await;
        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(ShardError::StreamEnded)));
    })
    .await;
}

#[compio::test]
async fn test_follower_commit_offset_last_entry() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], 0))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(fc.settled_role().await, Role::Follower);
        env.eventually(async || fc.applied_offset().await == 0)
            .await;
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("0"));
        assert_eq!(read_value(&fc, "b").await.as_deref(), Some("1"));
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_new_term_wakes_the_state_applier() {
    for last in [add_request(1, 2, &[("a", "2")], 1), advertisement(1)] {
        simulate(async move |env| {
            let fc = env.replicating_follower().await;
            let stream = env.append_entries(&fc, 1);
            for offset in 0..2 {
                stream
                    .add_request(add_request(
                        1,
                        offset,
                        &[("a", &offset.to_string())],
                        INVALID_OFFSET,
                    ))
                    .await;
            }
            stream.add_request(last.clone()).await;
            stream.end().await.unwrap();

            let res = new_term(&fc, 2).await.unwrap();
            assert_eq!(res.commit_offset, 1);
            env.eventually(async || fc.applied_offset().await == 1)
                .await;
            assert_eq!(read_value(&fc, "a").await.as_deref(), Some("1"));
            fc.close().await.unwrap();
        })
        .await;
    }
}

#[compio::test]
async fn test_follower_controller_state_applier_logs_a_log_that_starts_after_the_database() {
    simulate(async move |env| {
        let logs = capture_logs();
        let fc = env.open().await;
        fc.wal().await.reset(5, 0).await.unwrap();
        append(&fc, 1, 5..8).await;
        fc.close().await.unwrap();
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, 7).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream.add_request(advertisement(7)).await;
        oxia_rt::sleep(Duration::from_secs(1)).await;
        assert_eq!(fc.applied_offset().await, INVALID_OFFSET);
        assert!(matches!(
            stream.cancel().await,
            Err(ShardError::StreamEnded)
        ));
        fc.close().await.unwrap();
        let logs = logs.lines("oxia_shard");
        let failed = "Failed to apply a committed entry, retrying";
        assert!(logs.iter().any(|line| line.contains(failed)), "{logs:#?}");
    })
    .await;
}

#[compio::test]
async fn test_follower_rejected_write() {
    let sequential_put = |value: &str, deltas: &[u64]| {
        let mut put = put("s", value);
        put.partition_key = Some("s".into());
        put.sequence_key_delta = deltas.to_vec();
        put
    };
    for rejected in [
        puts(vec![sequential_put("1", &[1])]),
        WriteRequest {
            delete_ranges: vec![delete_range("a", "")],
            ..WriteRequest::default()
        },
    ] {
        simulate(async move |env| {
            let natural = Some(Encoder::Natural);
            let db = env.databases.open(NAMESPACE, SHARD, natural).await;
            db.unwrap().close().await.unwrap();
            let fc = env.replicating_follower().await;
            let stream = env.append_entries(&fc, 1);
            let append = |offset, request, commit_offset| {
                let mut entry = write_entry(offset, request);
                entry.term = 1;
                Append {
                    term: 1,
                    entry: entry.into(),
                    commit_offset,
                    ..Append::default()
                }
            };
            let first = puts(vec![put("a", "a"), sequential_put("0", &[1, 1])]);
            stream.add_request(append(0, first, INVALID_OFFSET)).await;
            stream.add_request(append(1, rejected.clone(), 0)).await;
            let last = puts(vec![put("b", "b")]);
            stream.add_request(append(2, last, 2)).await;
            for offset in 0..3 {
                assert_eq!(stream.get_response().await, offset);
            }
            while fc.applied_offset().await != 2 {
                oxia_rt::sleep(Duration::from_millis(10)).await;
            }

            let keys = list(&fc.db().await.unwrap(), &ListRequest::default()).await;
            assert_eq!(
                keys,
                ["a", "b", "s-00000000000000000001-00000000000000000001"]
            );

            fc.close().await.unwrap();
            stream.join().await.unwrap_err();
            let fc = env.open().await;
            assert_eq!(fc.applied_offset().await, 2);
            fc.close().await.unwrap();
        })
        .await;
    }
}

#[compio::test]
async fn test_follower_controller_state_applier_retries_entries_failing_to_apply() {
    simulate(async move |env| {
        let logs = capture_logs();
        let fc = env.replicating_follower().await;
        let stream = env.append_entries(&fc, 1);
        let mut append = add_request(1, 0, &[("a", "0")], 0);
        append.entry.as_option_mut().unwrap().value = vec![0xff];
        stream.add_request(append).await;
        assert_eq!(stream.get_response().await, 0);
        oxia_rt::sleep(Duration::from_secs(1)).await;
        assert_eq!(fc.applied_offset().await, INVALID_OFFSET);
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
        let logs = logs.lines("oxia_shard");
        let retries = logs
            .iter()
            .filter(|line| line.contains("Failed to apply a committed entry, retrying"))
            .count();
        assert!(retries > 1, "{logs:#?}");
    })
    .await;
}

/// The log trims the segments that the database applied once it flushed it:
/// a crash of the database after the trim loses none of their entries.
#[compio::test]
async fn test_follower_crash_after_wal_trim() {
    // A few segments of 128 KiB
    let last = 20;
    simulate(async move |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        let value = "v".repeat(64 * 1024);
        for offset in 0..=last {
            let key = format!("key-{offset:04}");
            let append = add_request(1, offset, &[(&key, &value)], offset - 1);
            stream.add_request(append).await;
            assert_eq!(stream.get_response().await, offset);
        }
        env.eventually(async || fc.applied_offset().await == last - 1)
            .await;
        env.eventually(async || fc.wal().await.first_offset() > 0)
            .await;

        drop(stream);
        // The log is on the disk, which the crash of the store doesn't reach
        fc.close_log().await;
        let crashed = env.crash(fc);
        let fc = crashed.open().await;
        // The database has every entry that the log no longer has
        let first = fc.log().await.first_offset();
        let commit = fc.applied_offset().await;
        assert!(first > 0 && commit >= first - 1, "{first} {commit}");

        new_term(&fc, 2).await.unwrap();
        let stream = env.append_entries(&fc, 2);
        let next = last + 1;
        let key = format!("key-{next:04}");
        stream
            .add_request(add_request(2, next, &[(&key, &value)], next))
            .await;
        env.eventually(async || fc.applied_offset().await == next)
            .await;
        for offset in 0..=next {
            let key = format!("key-{offset:04}");
            assert_eq!(read_value(&fc, &key).await, Some(value.clone()), "{key}");
        }
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    })
    .await;
}

#[compio::test]
async fn test_follower_applies_entries_replaced_after_truncate() {
    simulate(async move |env| {
        let fc = env.replicating_follower().await;
        let stream = env.append_entries(&fc, 1);
        for offset in 0..5 {
            let key = format!("k{offset}");
            stream
                .add_request(add_request(1, offset, &[(&key, "term-1")], INVALID_OFFSET))
                .await;
            assert_eq!(stream.get_response().await, offset);
        }
        assert!(matches!(
            stream.cancel().await,
            Err(ShardError::StreamEnded)
        ));

        new_term(&fc, 2).await.unwrap();
        truncate(&fc, 2, 1).await.unwrap();
        let stream = env.append_entries(&fc, 2);
        for offset in 2..5 {
            let key = format!("k{offset}");
            stream
                .add_request(add_request(2, offset, &[(&key, "term-2")], 4))
                .await;
            assert_eq!(stream.get_response().await, offset);
        }
        env.eventually(async || fc.applied_offset().await == 4)
            .await;
        for offset in 0..5 {
            let expected = if offset < 2 { "term-1" } else { "term-2" };
            let value = read_value(&fc, &format!("k{offset}")).await;
            assert_eq!(value.as_deref(), Some(expected), "{offset}");
        }
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    })
    .await;
}

/// A follower applies the committed entries that its log holds, and none past them:
/// neither those that the leader committed and that it doesn't hold yet, nor those that
/// it holds and that the leader hasn't committed.
#[compio::test]
async fn test_follower_applies_what_is_committed_and_held() {
    simulate(async |env| {
        let fc = env.replicating_follower().await;
        env.append_uncommitted_entries(&fc, 2).await;
        oxia_rt::sleep(Duration::from_millis(50)).await;
        assert_eq!(fc.applied_offset().await, INVALID_OFFSET);

        let stream = env.append_entries(&fc, 1);
        stream.add_request(advertisement(0)).await;
        env.eventually(async || fc.applied_offset().await == 0)
            .await;
        stream.add_request(advertisement(5)).await;
        env.eventually(async || fc.applied_offset().await == 1)
            .await;
        stream.end().await.unwrap();
        fc.close().await.unwrap();
    })
    .await;
}

/// An entry at another offset than its own, which a log written before the log
/// refused such an append can hold, isn't applied.
#[compio::test]
async fn test_follower_does_not_apply_a_misplaced_entry() {
    simulate(async |env| {
        let logs = capture_logs();
        let fc = env.replicating_follower().await;
        let misplaced = entry(1, 7).encode_to_vec();
        fc.wal().await.append(0, &misplaced).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream.add_request(advertisement(0)).await;
        oxia_rt::sleep(Duration::from_millis(500)).await;
        assert_eq!(fc.applied_offset().await, INVALID_OFFSET);
        stream.end().await.unwrap();
        fc.close().await.unwrap();
        let logs = logs.lines("oxia_shard");
        let failed = "the entry of offset 7 was appended at offset 0";
        assert!(logs.iter().any(|line| line.contains(failed)), "{logs:#?}");
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_state_applier_logs_at_debug_level() {
    simulate(async move |env| {
        let logs = capture_logs();
        let fc = env.replicating_follower().await;
        env.append_uncommitted_entries(&fc, 1).await;
        let stream = env.append_entries(&fc, 1);
        stream.add_request(advertisement(0)).await;
        env.eventually(async || fc.applied_offset().await == 0)
            .await;
        stream.end().await.unwrap();
        fc.close().await.unwrap();
        let logs = logs.lines("oxia_shard::state::apply_committed");
        let applied = "Applying a committed entry";
        assert!(logs.iter().any(|line| line.contains(applied)), "{logs:#?}");
    })
    .await;
}
