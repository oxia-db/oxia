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

use oxia_proto::io::oxia::proto::v1::{ListRequest, WriteRequest};
use oxia_proto::replication::Append;

use std::rc::Rc;

use oxia_key::compare::Encoder;

use super::super::error::FollowerError;
use super::super::follower_controller::FollowerController;
use super::fixtures::*;
use crate::controller::follow::appended_entries::MAX_APPENDED_ENTRIES;
use crate::controller::lead::WrapperUpdateCallback;
use crate::controller::lead::leader_controller::tests::trimming_wal_factory;
use crate::controller::statemachine::tests::write_entry;
use crate::controller::term::Role;
use oxia_db::tests::{delete_range, list, put, puts};
use oxia_db::{Db, INVALID_TERM};
use oxia_wal::INVALID_OFFSET;

#[test]
fn test_follower() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.role(), Role::NotMember);

        let fence_res = new_term(&fc, 1).await.unwrap();
        assert_eq!(head(&fence_res), (INVALID_TERM, INVALID_OFFSET));
        assert_eq!(fc.role(), Role::Fenced);
        assert_eq!(fc.term(), 1);

        let truncate_resp = truncate(&fc, 1, 1, 0).await.unwrap();
        assert_eq!(truncate_resp.head_entry_id.term, 1);
        assert_eq!(truncate_resp.head_entry_id.offset, INVALID_OFFSET);
        assert_eq!(fc.role(), Role::Follower);

        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(fc.role(), Role::Follower);
        stream
            .add_request(add_request(1, 1, &[("a", "4"), ("b", "5")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 1);
        assert_eq!(fc.role(), Role::Follower);
        assert_eq!(fc.term(), 1);

        fc.close().await.unwrap();
        stream.join().await.unwrap_err();

        let fc = env.open().await;
        assert_eq!(fc.role(), Role::Fenced);
        assert_eq!(fc.term(), 1);
        new_term(&fc, 2).await.unwrap();
        assert_eq!(fc.role(), Role::Fenced);
        assert_eq!(fc.term(), 2);
        let truncate_resp = truncate(&fc, 2, 1, 0).await.unwrap();
        assert_eq!(truncate_resp.head_entry_id.term, 2);
        assert_eq!(fc.role(), Role::Follower);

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
            assert_eq!(fc.role(), Role::Follower);
            assert_eq!(fc.term(), 2);
        }

        assert_eq!(read_value(&fc, "a").await, None);
        assert_eq!(read_value(&fc, "b").await, None);

        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));
    });
}

#[test]
fn test_reading_up_to_commit_offset() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, 0, INVALID_OFFSET).await.unwrap();
        assert_eq!(fc.role(), Role::Follower);

        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], INVALID_OFFSET))
            .await;
        stream
            .add_request(add_request(1, 1, &[("a", "2"), ("b", "3")], 0))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(stream.get_response().await, 1);
        env.eventually(|| fc.commit_offset() == 0).await;

        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("0"));
        assert_eq!(read_value(&fc, "b").await.as_deref(), Some("1"));

        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));
    });
}

#[test]
fn test_follower_advance_commit_offset_to_head() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], 10))
            .await;
        assert_eq!(stream.get_response().await, 0);
        env.eventually(|| fc.commit_offset() == 0).await;
        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));
    });
}

#[test]
fn test_follower_commit_offset_last_entry() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], 0))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(fc.role(), Role::Follower);
        env.eventually(|| fc.commit_offset() == 0).await;
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("0"));
        assert_eq!(read_value(&fc, "b").await.as_deref(), Some("1"));
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    });
}

#[test]
fn test_follower_controller_new_term_wakes_the_state_applier() {
    for last in [add_request(1, 2, &[("a", "2")], 1), advertisement(1)] {
        simulate(async move |env| {
            let fc = env.replicating_follower().await;
            let held = fc.wal.hold_syncs().await;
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
            env.eventually(|| fc.advertised_commit_offset.get() == 1)
                .await;
            let canceled = env.runtime.spawn(stream.cancel());
            yield_now().await;
            drop(held);
            assert!(matches!(canceled.await, Err(FollowerError::Canceled)));
            assert_eq!(fc.commit_offset(), INVALID_OFFSET);

            let res = new_term(&fc, 2).await.unwrap();
            assert_eq!(res.commit_offset, 1);
            env.eventually(|| fc.commit_offset() == 1).await;
            assert_eq!(read_value(&fc, "a").await.as_deref(), Some("1"));
            fc.close().await.unwrap();
        });
    }
}

#[test]
fn test_follower_controller_state_applier_logs_at_debug_level() {
    simulate(async move |env| {
        let logs = capture_logs();
        let fc = env.replicating_follower().await;
        env.append_uncommitted_entries(&fc, 1).await;
        let stream = env.append_entries(&fc, 1);
        stream.add_request(advertisement(0)).await;
        env.eventually(|| fc.commit_offset() == 0).await;
        assert!(matches!(
            stream.cancel().await,
            Err(FollowerError::Canceled)
        ));
        fc.close().await.unwrap();
        let logs = logs.lines("follower_controller");
        for message in ["Apply committed entries", "Reading entry"] {
            assert!(logs.iter().any(|line| line.contains(message)), "{logs:#?}");
        }
    });
}

#[test]
fn test_follower_controller_state_applier_logs_a_log_that_starts_after_the_database() {
    simulate(async move |env| {
        let logs = capture_logs();
        let fc = env.open().await;
        append(&fc, 1, 5..8).await;
        fc.close().await.unwrap();
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, 1, 7).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream.add_request(advertisement(7)).await;
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(fc.commit_offset(), INVALID_OFFSET);
        assert!(matches!(
            stream.cancel().await,
            Err(FollowerError::Canceled)
        ));
        fc.close().await.unwrap();
        let logs = logs.lines("follower_controller");
        let failed = "Error opening reader used for applying committed entries";
        assert!(logs.iter().any(|line| line.contains(failed)), "{logs:#?}");
    });
}

#[test]
fn test_follower_rejected_write() {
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
            let db = Db::open(&env.kv, NAMESPACE, SHARD, Some(Encoder::Natural))
                .await
                .unwrap();
            db.close().await.unwrap();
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
            while fc.commit_offset() != 2 {
                env.runtime.sleep(Duration::from_millis(10)).await;
            }

            let keys = list(&fc.db().unwrap(), &ListRequest::default()).await;
            assert_eq!(
                keys,
                ["a", "b", "s-00000000000000000001-00000000000000000001"]
            );

            fc.close().await.unwrap();
            stream.join().await.unwrap_err();
            let fc = env.open().await;
            assert_eq!(fc.commit_offset(), 2);
            fc.close().await.unwrap();
        });
    }
}

#[test]
fn test_follower_controller_state_applier_retries_entries_failing_to_apply() {
    simulate(async move |env| {
        let logs = capture_logs();
        let fc = env.replicating_follower().await;
        let stream = env.append_entries(&fc, 1);
        let mut append = add_request(1, 0, &[("a", "0")], 0);
        append.entry.as_option_mut().unwrap().value = vec![0xff];
        stream.add_request(append).await;
        assert_eq!(stream.get_response().await, 0);
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(fc.commit_offset(), INVALID_OFFSET);
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
        let logs = logs.lines("follower_controller");
        let retries = logs
            .iter()
            .filter(|line| line.contains("State applier failed, retrying"))
            .count();
        assert!(retries > 1, "{logs:#?}");
        assert!(reads_of(&logs, 0) >= 2, "{logs:#?}");
    });
}

#[test]
fn test_follower_controller_state_applier_retries_when_the_log_fails_to_read() {
    simulate(async move |env| {
        let logs = capture_logs();
        let (_wal, fc, last) = env.follower_failing_to_read().await;
        let stream = env.append_entries(&fc, 1);
        stream.add_request(advertisement(last)).await;
        let read_failed = || {
            logs.lines("follower_controller")
                .iter()
                .filter(|line| line.contains("Error reading committed entry"))
                .count()
        };
        env.eventually(|| read_failed() > 1).await;
        assert_eq!(fc.commit_offset(), 4);
        stream.cancel().await.unwrap_err();
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_crash_after_wal_trim() {
    simulate(async move |env| {
        let wal = trimming_wal_factory(&env.runtime, env.wal_dir.path(), Duration::from_secs(3600));
        let fc = FollowerController::new(
            Rc::clone(&env.kv),
            &wal,
            env.runtime.clone(),
            NAMESPACE,
            SHARD,
            None,
        )
        .await
        .unwrap();
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        let value = "v".repeat(500);
        // Written two hours ago: past the retention. A roll-over trims the
        // segments before it once their entries are committed
        let timestamp = fc.now_millis() - 2 * 3600 * 1000;
        let mut last = -1;
        while fc.wal.first_offset() <= 0 {
            assert!(last < 2000, "the log isn't trimmed");
            last += 1;
            let key = format!("key-{last:04}");
            let mut append = add_request(1, last, &[(&key, &value)], last - 1);
            append.entry.as_option_mut().unwrap().timestamp = timestamp;
            stream.add_request(append).await;
            assert_eq!(stream.get_response().await, last);
            env.eventually(|| fc.commit_offset() == last - 1).await;
        }

        drop(stream);
        let crashed = env.crash(fc);
        let wal = trimming_wal_factory(&env.runtime, env.wal_dir.path(), Duration::from_secs(3600));
        let fc = FollowerController::new(
            Rc::clone(&crashed.kv),
            &wal,
            env.runtime.clone(),
            NAMESPACE,
            SHARD,
            None,
        )
        .await
        .unwrap();
        assert!(fc.wal.first_offset() > 0);
        assert!(fc.commit_offset() >= fc.wal.first_offset() - 1);

        new_term(&fc, 2).await.unwrap();
        let stream = env.append_entries(&fc, 2);
        let next = last + 1;
        let key = format!("key-{next:04}");
        stream
            .add_request(add_request(2, next, &[(&key, &value)], next))
            .await;
        env.eventually(|| fc.commit_offset() == next).await;
        for offset in 0..=next {
            let key = format!("key-{offset:04}");
            assert_eq!(read_value(&fc, &key).await, Some(value.clone()), "{key}");
        }
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    });
}

#[test]
fn test_follower_applies_received_entries_without_reading_wal() {
    simulate(async move |env| {
        let logs = capture_logs();
        let fc = env.replicating_follower().await;
        let stream = env.append_entries(&fc, 1);
        for offset in 0..10 {
            let value = format!("v{offset}");
            stream
                .add_request(add_request(1, offset, &[("k", &value)], offset - 1))
                .await;
            assert_eq!(stream.get_response().await, offset);
            env.eventually(|| fc.commit_offset() == offset - 1).await;
        }
        stream.add_request(advertisement(9)).await;
        env.eventually(|| fc.commit_offset() == 9).await;
        assert_eq!(read_value(&fc, "k").await.as_deref(), Some("v9"));
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
        let logs = logs.lines("follower_controller");
        for offset in 0..10 {
            assert_eq!(reads_of(&logs, offset), 0, "{offset}: {logs:#?}");
        }
    });
}

#[test]
fn test_follower_reads_each_committed_entry_once() {
    simulate(async move |env| {
        let logs = capture_logs();
        let fc = env.replicating_follower().await;
        env.append_uncommitted_entries(&fc, 10).await;
        let stream = env.append_entries(&fc, 1);
        for offset in 0..10 {
            stream.add_request(advertisement(offset)).await;
            env.eventually(|| fc.commit_offset() == offset).await;
        }
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("9"));
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
        let logs = logs.lines("follower_controller");
        for offset in 0..10 {
            assert_eq!(reads_of(&logs, offset), 1, "{offset}: {logs:#?}");
        }
    });
}

#[test]
fn test_follower_reads_entries_past_appended_bound_from_wal() {
    let entries = MAX_APPENDED_ENTRIES as i64 + 10;
    simulate(async move |env| {
        let logs = capture_logs();
        let fc = env.replicating_follower().await;
        let stream = env.append_entries(&fc, 1);
        for offset in 0..entries {
            let value = format!("v{offset}");
            stream
                .add_request(add_request(1, offset, &[("k", &value)], INVALID_OFFSET))
                .await;
            assert_eq!(stream.get_response().await, offset);
        }
        stream.add_request(advertisement(entries - 1)).await;
        env.eventually(|| fc.commit_offset() == entries - 1).await;
        let last = format!("v{}", entries - 1);
        assert_eq!(read_value(&fc, "k").await, Some(last));
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
        let logs = logs.lines("follower_controller");
        for offset in 0..entries {
            let reads = usize::from(offset >= MAX_APPENDED_ENTRIES as i64);
            assert_eq!(reads_of(&logs, offset), reads, "{offset}");
        }
    });
}

#[test]
fn test_follower_applies_entries_once_synced() {
    logged_test(|runtime| async move {
        let mut lagged = false;
        for round in 0..16 {
            let logs = capture_logs();
            let env = Env::sim(runtime.clone());
            let fc = env.replicating_follower().await;
            let stream = env.append_entries(&fc, 1);
            let held = fc.wal.hold_syncs().await;
            stream
                .add_request(add_request(1, 0, &[("k", "v0")], INVALID_OFFSET))
                .await;
            env.eventually(|| fc.last_appended_offset.get() == 0).await;
            drop(held);
            stream
                .add_request(add_request(1, 1, &[("k", "v1")], 1))
                .await;
            let held = fc.wal.hold_syncs().await;
            env.runtime.sleep(Duration::from_secs(1)).await;
            let applied_while_held = fc.commit_offset();
            assert!(applied_while_held <= fc.wal.last_offset());
            drop(held);

            stream.add_request(advertisement(1)).await;
            env.eventually(|| fc.commit_offset() == 1).await;
            assert_eq!(read_value(&fc, "k").await.as_deref(), Some("v1"));
            fc.close().await.unwrap();
            stream.join().await.unwrap_err();
            let lag = logs.lines("follower_controller").iter().any(|line| {
                line.contains("Apply committed entries")
                    && line.contains("max_inclusive=1")
                    && line.contains("head_offset=0")
            });
            if lag {
                assert_eq!(applied_while_held, 0, "{round}");
            }
            lagged |= lag;
        }
        assert!(lagged);
    });
}

#[test]
fn test_follower_applies_entries_replaced_after_truncate() {
    simulate(async move |env| {
        let logs = capture_logs();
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
            Err(FollowerError::Canceled)
        ));

        new_term(&fc, 2).await.unwrap();
        truncate(&fc, 2, 1, 1).await.unwrap();
        let stream = env.append_entries(&fc, 2);
        for offset in 2..5 {
            let key = format!("k{offset}");
            stream
                .add_request(add_request(2, offset, &[(&key, "term-2")], 4))
                .await;
            assert_eq!(stream.get_response().await, offset);
        }
        env.eventually(|| fc.commit_offset() == 4).await;
        for offset in 0..5 {
            let expected = if offset < 2 { "term-1" } else { "term-2" };
            let value = read_value(&fc, &format!("k{offset}")).await;
            assert_eq!(value.as_deref(), Some(expected), "{offset}");
        }
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
        let logs = logs.lines("follower_controller");
        for offset in 0..5 {
            let reads = usize::from(offset < 2);
            assert_eq!(reads_of(&logs, offset), reads, "{offset}: {logs:#?}");
        }
    });
}

#[test]
fn test_follower_controller_process_committed_entries_loop_stops_after_max_inclusive() {
    simulate(async |env| {
        let fc = env.replicating_follower().await;
        env.append_uncommitted_entries(&fc, 2).await;
        let generation = fc.snapshot_generation.get();
        let mut callback = WrapperUpdateCallback::default();
        fc.apply_wal_entries(generation, INVALID_OFFSET, &mut callback)
            .await
            .unwrap();
        assert_eq!(fc.commit_offset(), INVALID_OFFSET);
        fc.apply_wal_entries(generation, 0, &mut callback)
            .await
            .unwrap();
        assert_eq!(fc.commit_offset(), 0);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_process_committed_entries_loop_stops_at_wal_end() {
    simulate(async |env| {
        let fc = env.replicating_follower().await;
        env.append_uncommitted_entries(&fc, 2).await;
        let generation = fc.snapshot_generation.get();
        let mut callback = WrapperUpdateCallback::default();
        fc.apply_wal_entries(generation, 5, &mut callback)
            .await
            .unwrap();
        assert_eq!(fc.commit_offset(), 1);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_process_committed_entries_discards_the_entries_read_before_a_snapshot()
{
    simulate(async |env| {
        let logs = capture_logs();
        let fc = env.replicating_follower().await;
        env.append_uncommitted_entries(&fc, 2).await;
        let read_before = fc.snapshot_generation.get();
        fc.snapshot_generation.set(read_before + 1);
        let mut callback = WrapperUpdateCallback::default();
        fc.apply_wal_entries(read_before, 1, &mut callback)
            .await
            .unwrap();
        assert_eq!(fc.commit_offset(), INVALID_OFFSET);
        assert!(logs.lines("follower_controller").iter().any(|line| {
            line.contains("Discarded the committed entries read before the snapshot install")
        }));
        fc.close().await.unwrap();
    });
}
