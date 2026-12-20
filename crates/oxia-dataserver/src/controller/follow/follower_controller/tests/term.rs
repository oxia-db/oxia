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

use oxia_proto::replication::{NewTermOptions, NewTermRequest};

use std::cell::Cell;
use std::rc::Rc;

use buffa::EnumValue;
use oxia_common::compare::Encoder;
use oxia_common::rpc::grpc::Code;
use oxia_proto::replication::{Feature, ServingStatus};

use super::super::error::FollowerError;
use super::fixtures::*;
use crate::db::INVALID_TERM;
use crate::db::kvstore::tests::Op;
use crate::wal::INVALID_OFFSET;

#[test]
fn test_follower_new_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);

        let err = new_term(&fc, 0).await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 0,
                    current: 1
                }
            ),
            "{err}"
        );
        assert_eq!(err.to_string(), "oxia: invalid term");
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);

        new_term(&fc, 1).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);

        new_term(&fc, 3).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 3);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_new_term_returns_the_head_of_the_log() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        append(&fc, 1, 0..3).await;
        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(head(&res), (1, 2));
        assert_eq!(res.commit_offset, Some(INVALID_OFFSET));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_truncate_after_restart() {
    simulate(async |env| {
        let fc = env.open().await;
        let err = truncate(&fc, 1, 0, 0).await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidStatus {
                    status: ServingStatus::NOT_MEMBER
                }
            ),
            "{err}"
        );
        assert_eq!(err.to_string(), "oxia: invalid status");
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        new_term(&fc, 2).await.unwrap();
        fc.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::FENCED);
        let tr = truncate(&fc, 2, -1, -1).await.unwrap();
        assert_eq!((tr.head_entry_id.term, tr.head_entry_id.offset), (2, -1));
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_persistent_term() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        assert_eq!(fc.term(), INVALID_TERM);
        let fence_res = new_term(&fc, 4).await.unwrap();
        assert_eq!(head(&fence_res), (INVALID_TERM, INVALID_OFFSET));
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 4);
        fc.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 4);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_reject_truncate_invalid_term() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        let fence_res = new_term(&fc, 5).await.unwrap();
        assert_eq!(head(&fence_res), (INVALID_TERM, INVALID_OFFSET));
        for term in [4, 6] {
            let err = truncate(&fc, term, 1, 0).await.unwrap_err();
            assert!(matches!(err, FollowerError::InvalidTerm { .. }), "{err}");
            assert_eq!(fc.status(), ServingStatus::FENCED);
            assert_eq!(fc.term(), 5);
        }
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_new_term_rejects_unsupported_feature() {
    simulate(async |env| {
        let fc = env.open().await;
        let request = |feature: EnumValue<Feature>| NewTermRequest {
            term: 1,
            options: NewTermOptions {
                enable_notifications: true,
                features: vec![feature],
                ..NewTermOptions::default()
            }
            .into(),
            ..NewTermRequest::default()
        };
        let err = new_term_with(&fc, &request(EnumValue::from(999)))
            .await
            .unwrap_err();
        assert!(
            matches!(err, FollowerError::UnsupportedFeatures { term: 1, .. }),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "term 1 pins features [Unknown(999)] not supported by this binary: oxia: unsupported \
             features"
        );
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);

        let res = new_term_with(&fc, &request(Feature::FEATURE_DB_CHECKSUM.into()))
            .await
            .unwrap();
        assert!(res.features_enabled.is_empty());
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);
        fc.close().await.unwrap();
    });
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_follower_controller_new_term_converts_database_to_term_key_sorting() {
    on_disk("follower-converts", async |env| {
        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        assert_eq!(fc.db().unwrap().encoder(), Encoder::Hierarchical);

        new_term_with(&fc, &natural_term(1)).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.db().unwrap().encoder(), Encoder::Natural);

        env.fs.fail_when(|op, _| op == Op::Lock);
        new_term(&fc, 2).await.unwrap();
        new_term_with(&fc, &natural_term(3)).await.unwrap();
        env.fs.heal();
        fc.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.term(), 3);
        assert_eq!(fc.db().unwrap().encoder(), Encoder::Natural);
        fc.close().await.unwrap();
    });
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_follower_controller_new_term_converts_database_with_records() {
    on_disk("follower-converts-records", async |env| {
        let fc = env.follower_with_records().await;

        new_term_with(&fc, &natural_term(2)).await.unwrap();
        assert_eq!(fc.db().unwrap().encoder(), Encoder::Natural);
        assert_eq!(fc.commit_offset(), 1);
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("1"));

        truncate(&fc, 2, 1, 1).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        fc.close().await.unwrap();
    });
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_follower_controller_new_term_recovers_from_failed_conversion() {
    for case in ["flush", "open"] {
        on_disk("follower-failed-conversion", async |env| {
            let dir = env.kv.database_dir(NAMESPACE, SHARD);
            let fc = env.open().await;
            if case == "flush" {
                apply(&fc.db().unwrap(), &entry(1, 0)).await;
                env.fs.fail_when(move |op, path| {
                    op == Op::Create
                        && path.parent() == Some(&dir)
                        && path.extension().is_some_and(|ext| ext == "sst")
                });
            } else {
                env.fs
                    .fail_when(move |op, path| op == Op::Lock && path.parent() != Some(&dir));
            }

            let err = new_term_with(&fc, &natural_term(2)).await.unwrap_err();
            assert!(matches!(err, FollowerError::Unavailable { .. }), "{err}");
            assert!(
                err.to_string().starts_with("database conversion failed: ")
                    && err.to_string().contains("injected"),
                "{case}: {err}"
            );
            assert_eq!(fc.status(), ServingStatus::NOT_MEMBER, "{case}");
            assert_eq!(fc.db().unwrap().encoder(), Encoder::Hierarchical);

            env.fs.heal();
            new_term_with(&fc, &natural_term(2)).await.unwrap();
            assert_eq!(fc.db().unwrap().encoder(), Encoder::Natural);
            fc.close().await.unwrap();
        });
    }
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_follower_controller_new_term_fails_to_recover_database() {
    for delete_shard in [false, true] {
        on_disk("follower-no-recovery", async |env| {
            let fc = env.open().await;

            env.fs.fail_when(|op, _| op == Op::Lock);
            let err = new_term_with(&fc, &natural_term(1)).await.unwrap_err();
            assert!(matches!(err, FollowerError::Unavailable { .. }), "{err}");
            assert!(err.to_string().contains("injected (Lock)"), "{err}");
            assert!(fc.db.borrow().is_none());

            env.fs.heal();
            if delete_shard {
                delete(&fc, 1).await.unwrap();
            } else {
                fc.close().await.unwrap();
            }
        });
    }
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_follower_controller_new_term_converts_after_interrupted_conversion() {
    on_disk("follower-interrupted-conversion", async |env| {
        let fc = env.follower_with_records().await;
        let mut tmp = env.kv.database_dir(NAMESPACE, SHARD).into_os_string();
        tmp.push("-tmp-natural");
        env.fs
            .fail_when(move |op, path| op == Op::Rename && path == tmp);

        new_term_with(&fc, &natural_term(2)).await.unwrap_err();
        env.fs.heal();
        assert_eq!(fc.db().unwrap().encoder(), Encoder::Hierarchical);
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("1"));
        fc.close().await.unwrap();

        let fc = env.open().await;
        new_term_with(&fc, &natural_term(2)).await.unwrap();
        assert_eq!(fc.db().unwrap().encoder(), Encoder::Natural);
        assert_eq!(fc.commit_offset(), 1);
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("1"));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_new_term_fails_when_term_update_or_wal_sync_fails() {
    dst_test(|runtime| async move {
        let mut contexts = Vec::new();
        let cases = [false, true].map(|reopened| (1..=40).map(move |n| (reopened, n)));
        for (reopened, n) in cases.into_iter().flatten() {
            let failed = {
                let env = Env::sim(runtime.clone());
                let fc = if reopened {
                    env.follower_with_records().await.close().await.unwrap();
                    env.open().await
                } else {
                    let fc = env.replicating_follower().await;
                    fc.wal.append_async(&entry(1, 0), None).await.unwrap();
                    fc
                };
                env.fs.fail_at(n);
                let result = new_term(&fc, 2).await;
                env.fs.stop_failing();
                let _ = fc.close().await;
                result.err()
            };
            match failed {
                Some(FollowerError::Unavailable { context, .. }) => contexts.push(context),
                Some(err) => panic!("{n}: {err}"),
                None => {}
            }
        }
        assert!(
            contexts.iter().any(|c| c == "persistent term failed"),
            "{contexts:?}"
        );
        assert!(
            contexts.iter().any(|c| c == "wal sync failed"),
            "{contexts:?}"
        );
        assert!(
            contexts.iter().any(|c| c == "get head entry failed"),
            "{contexts:?}"
        );
    });
}

#[test]
fn test_follower_controller_new_term_rejects_term_fenced_while_waiting_for_the_lock() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let lock = fc.rw_mutex.read().await;
        let fenced = {
            let fc = Rc::clone(&fc);
            env.runtime.spawn(async move { new_term(&fc, 2).await })
        };
        env.runtime.sleep(Duration::from_millis(1)).await;
        fc.term.set(3);
        drop(lock);
        let err = fenced.await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 2,
                    current: 3
                }
            ),
            "{err}"
        );
        let err = new_term(&fc, 2).await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 2,
                    current: 3
                }
            ),
            "{err}"
        );
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_truncate_fails_when_wal_truncate_fails() {
    dst_test(|runtime| async move {
        let mut failures = Vec::new();
        for n in 1.. {
            let failed = {
                let env = Env::sim(runtime.clone());
                let fc = env.replicating_follower().await;
                append(&fc, 1, 0..3).await;
                new_term(&fc, 2).await.unwrap();
                env.fs.fail_at(n);
                let result = truncate(&fc, 2, 1, 0).await;
                env.fs.stop_failing();
                let _ = fc.close().await;
                result.err()
            };
            match failed {
                Some(err) => failures.push(err.to_string()),
                None => break,
            }
        }
        assert!(!failures.is_empty());
        for failure in failures {
            assert!(
                failure.starts_with(
                    "failed to truncate wal. truncate-offset: 0 - wal-last-offset: 2: oxia: resource \
                     unavailable; "
                ),
                "{failure}"
            );
        }
    });
}

#[test]
fn test_follower_controller_truncate_refuses_below_the_commit_offset() {
    simulate(async |env| {
        env.write_db(1, 0..2).await;
        let fc = env.open().await;
        append(&fc, 1, 0..3).await;
        assert_eq!(fc.commit_offset(), 1);

        new_term(&fc, 2).await.unwrap();
        let err = truncate(&fc, 2, 1, 0).await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::TruncateBelowCommitOffset {
                    offset: 0,
                    commit_offset: 1
                }
            ),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "truncating below the commit offset. truncate-offset: 0 - commit-offset: 1: oxia: \
             resource conflict"
        );
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.wal.last_offset(), 2);
        let resp = truncate(&fc, 2, 1, 1).await.unwrap();
        assert_eq!(resp.head_entry_id.offset, 1);
        assert_eq!(fc.wal.last_offset(), 1);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_new_term_reports_the_advertised_commit_offset() {
    simulate(async |env| {
        let fc = env.replicating_follower().await;
        let stream = env.append_entries(&fc, 1);
        for offset in 0..2 {
            stream
                .add_request(add_request(1, offset, &[("a", "0")], INVALID_OFFSET))
                .await;
            assert_eq!(stream.get_response().await, offset);
        }
        stream.add_request(advertisement(1)).await;
        env.eventually(|| fc.advertised_commit_offset.get() == 1)
            .await;
        let (result, status) = stream.end_with_status().await;
        result.unwrap();
        assert_eq!(status.code(), Code::Ok);

        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(res.commit_offset, Some(1));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_duplicate_new_term_in_follower_state() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0"), ("b", "1")], 10))
            .await;
        assert_eq!(stream.get_response().await, 0);
        env.eventually(|| fc.commit_offset() == 0).await;

        let r = new_term(&fc, 1).await.unwrap();
        assert_eq!(head(&r), (1, 0));
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));

        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 1, &[("a", "1"), ("b", "2")], 11))
            .await;
        assert_eq!(stream.get_response().await, 1);
        env.eventually(|| fc.commit_offset() == 1).await;
        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));
    });
}

#[test]
fn test_follower_new_term_waits_for_pending_syncs() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);

        let held = fc.wal.hold_syncs().await;
        stream
            .add_request(add_request(1, 1, &[("a", "1")], INVALID_OFFSET))
            .await;
        env.eventually(|| get_status(&fc).unwrap().head_offset == 1)
            .await;
        let done = Rc::new(Cell::new(false));
        let fenced = {
            let (fc, done) = (Rc::clone(&fc), Rc::clone(&done));
            env.runtime.spawn(async move {
                let res = new_term(&fc, 2).await;
                done.set(true);
                res
            })
        };
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert!(!done.get());

        drop(held);
        let res = fenced.await.unwrap();
        assert_eq!(head(&res), (1, 1));
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_new_term_reports_the_advertised_commit_offset_while_reads_fail() {
    simulate(async move |env| {
        let logs = capture_logs();
        let fc = env.replicating_follower().await;
        env.append_uncommitted_entries(&fc, 3).await;
        fc.close().await.unwrap();
        let fc = env.open().await;
        truncate(&fc, 1, 1, 2).await.unwrap();

        let stream = env.append_entries(&fc, 1);
        env.fs.fail_at(1);
        stream.add_request(advertisement(1)).await;
        env.eventually(|| fc.advertised_commit_offset.get() == 1)
            .await;
        assert!(matches!(
            stream.cancel().await,
            Err(FollowerError::Canceled)
        ));

        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(res.commit_offset, Some(1));
        assert_eq!(fc.commit_offset(), INVALID_OFFSET);

        env.eventually(|| fc.commit_offset() == 1).await;
        let res = truncate(&fc, 2, INVALID_TERM, 1).await.unwrap();
        assert_eq!(res.head_entry_id.offset, 1);
        assert_eq!(fc.commit_offset(), 1);
        fc.close().await.unwrap();
        let logs = logs.lines("follower_controller");
        assert!(
            logs.iter()
                .any(|line| line.contains("Error reading committed entry")),
            "{logs:#?}"
        );
    });
}
