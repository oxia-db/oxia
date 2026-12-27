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

use crate::{FollowerHead, Leadership, NewTermConfig, Role, ShardControl};
use oxia_rt::spawn;

use buffa::EnumValue;
use oxia_key::compare::Encoder;
use oxia_proto::replication::{Append, Feature, LogEntry};

use super::fixtures::*;
use crate::error::ShardError;
use crate::state::leader::tests::become_leader;
use oxia_db::kvstore::tests::Op;
use oxia_db::tests::put_raw;
use oxia_db::{DatabaseReader, INVALID_OFFSET, INVALID_TERM};
use roble::Fs;

#[compio::test]
async fn test_follower_new_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 1);

        let err = new_term(&fc, 0).await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::TermInvalid {
                    term: 0,
                    current: 1
                }
            ),
            "{err}"
        );
        assert_eq!(err.to_string(), "oxia: invalid term");
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 1);

        new_term(&fc, 1).await.unwrap();
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 1);

        new_term(&fc, 3).await.unwrap();
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 3);
        fc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_follower_new_term_returns_the_head_of_the_log() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        append(&fc, 1, 0..3).await;
        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(head(&res), (1, 2));
        assert_eq!(res.commit_offset, INVALID_OFFSET);
        fc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_follower_truncate_after_restart() {
    simulate(async |env| {
        let fc = env.open().await;
        let err = truncate(&fc, 1, 0).await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::RoleInvalid {
                    role: Role::NotMember
                }
            ),
            "{err}"
        );
        assert_eq!(err.to_string(), "oxia: invalid status");
        assert_eq!(fc.settled_role().await, Role::NotMember);
        new_term(&fc, 2).await.unwrap();
        fc.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.settled_role().await, Role::Fenced);
        let tr = truncate(&fc, 2, -1).await.unwrap();
        assert_eq!(tr, -1);
        assert_eq!(fc.settled_role().await, Role::Follower);
        fc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_follower_persistent_term() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.settled_role().await, Role::NotMember);
        assert_eq!(fc.term().await, INVALID_TERM);
        let fence_res = new_term(&fc, 4).await.unwrap();
        assert_eq!(head(&fence_res), (INVALID_TERM, INVALID_OFFSET));
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 4);
        fc.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 4);
        fc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_follower_reject_truncate_invalid_term() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.settled_role().await, Role::NotMember);
        let fence_res = new_term(&fc, 5).await.unwrap();
        assert_eq!(head(&fence_res), (INVALID_TERM, INVALID_OFFSET));
        for term in [4, 6] {
            let err = truncate(&fc, term, 0).await.unwrap_err();
            assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
            assert_eq!(fc.settled_role().await, Role::Fenced);
            assert_eq!(fc.term().await, 5);
        }
        fc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_follower_new_term_rejects_unsupported_feature() {
    simulate(async |env| {
        let fc = env.open().await;
        let config = |feature: EnumValue<Feature>| NewTermConfig {
            notifications_enabled: true,
            features: vec![feature],
            ..NewTermConfig::default()
        };
        let err = new_term_with(&fc, 1, &config(EnumValue::from(999)))
            .await
            .unwrap_err();
        assert!(
            matches!(err, ShardError::TermFeaturesUnsupported { term: 1, .. }),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "term 1 pins features [Unknown(999)] not supported by this binary: oxia: unsupported \
             features"
        );
        assert_eq!(fc.settled_role().await, Role::NotMember);

        let res = new_term_with(&fc, 1, &config(Feature::FEATURE_DB_CHECKSUM.into()))
            .await
            .unwrap();
        assert!(res.features_enabled.is_empty());
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 1);
        fc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_new_term_converts_database_to_term_key_sorting() {
    on_disk("follower-converts", async |env| {
        let fc = env.open().await;
        assert_eq!(fc.settled_role().await, Role::NotMember);
        assert_eq!(fc.db().await.unwrap().key_sorting(), Encoder::Hierarchical);

        new_term_with(&fc, 1, &natural()).await.unwrap();
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.db().await.unwrap().key_sorting(), Encoder::Natural);

        env.fs.fail_when(|op, _| op == Op::Lock);
        new_term(&fc, 2).await.unwrap();
        new_term_with(&fc, 3, &natural()).await.unwrap();
        env.fs.heal();
        fc.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.term().await, 3);
        assert_eq!(fc.db().await.unwrap().key_sorting(), Encoder::Natural);
        fc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_new_term_converts_database_with_records() {
    on_disk("follower-converts-records", async |env| {
        let fc = env.follower_with_records().await;

        new_term_with(&fc, 2, &natural()).await.unwrap();
        assert_eq!(fc.db().await.unwrap().key_sorting(), Encoder::Natural);
        assert_eq!(fc.applied_offset().await, 1);
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("1"));

        truncate(&fc, 2, 1).await.unwrap();
        assert_eq!(fc.settled_role().await, Role::Follower);
        fc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_new_term_recovers_from_failed_conversion() {
    for case in ["flush", "open"] {
        on_disk("follower-failed-conversion", async |env| {
            let dir = env.databases.dir(NAMESPACE, SHARD);
            let fc = env.open().await;
            if case == "flush" {
                // A record for the close to flush
                put_raw(&fc.db().await.unwrap(), b"a", b"").await;
                env.fs.fail_when(move |op, path| {
                    op == Op::Create
                        && path.parent() == Some(&dir)
                        && path.extension().is_some_and(|ext| ext == "sst")
                });
            } else {
                env.fs
                    .fail_when(move |op, path| op == Op::Lock && path.parent() != Some(&dir));
            }

            let err = new_term_with(&fc, 2, &natural()).await.unwrap_err();
            assert!(matches!(err, ShardError::ChangeFailed { .. }), "{err}");
            assert!(
                err.to_string().starts_with("database conversion failed: ")
                    && err.to_string().contains("injected"),
                "{case}: {err}"
            );
            assert_eq!(fc.settled_role().await, Role::NotMember, "{case}");
            assert_eq!(fc.db().await.unwrap().key_sorting(), Encoder::Hierarchical);

            env.fs.heal();
            new_term_with(&fc, 2, &natural()).await.unwrap();
            assert_eq!(fc.db().await.unwrap().key_sorting(), Encoder::Natural);
            fc.close().await.unwrap();
        })
        .await;
    }
}

#[compio::test]
async fn test_follower_controller_new_term_fails_to_recover_database() {
    for delete_shard in [false, true] {
        on_disk("follower-no-recovery", async |env| {
            let fc = env.open().await;

            env.fs.fail_when(|op, _| op == Op::Lock);
            let err = new_term_with(&fc, 1, &natural()).await.unwrap_err();
            assert!(matches!(err, ShardError::ChangeFailed { .. }), "{err}");
            assert!(err.to_string().contains("injected (Lock)"), "{err}");
            assert!(matches!(get_status(&fc).await, Err(ShardError::NotMember)));

            env.fs.heal();
            if delete_shard {
                delete(&fc, 1).await.unwrap();
            } else {
                fc.close().await.unwrap();
            }
        })
        .await;
    }
}

#[compio::test]
async fn test_follower_controller_new_term_converts_after_interrupted_conversion() {
    on_disk("follower-interrupted-conversion", async |env| {
        let fc = env.follower_with_records().await;
        let mut tmp = env.databases.dir(NAMESPACE, SHARD).into_os_string();
        tmp.push("-tmp-natural");
        env.fs
            .fail_when(move |op, path| op == Op::Rename && path == tmp);

        new_term_with(&fc, 2, &natural()).await.unwrap_err();
        env.fs.heal();
        assert_eq!(fc.db().await.unwrap().key_sorting(), Encoder::Hierarchical);
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("1"));
        fc.close().await.unwrap();

        let fc = env.open().await;
        new_term_with(&fc, 2, &natural()).await.unwrap();
        assert_eq!(fc.db().await.unwrap().key_sorting(), Encoder::Natural);
        assert_eq!(fc.applied_offset().await, 1);
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("1"));
        fc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_new_term_fails_when_term_update_or_wal_sync_fails() {
    let _logged = log_to_nowhere();
    let mut contexts = Vec::new();
    let cases = [false, true].map(|reopened| (1..=40).map(move |n| (reopened, n)));
    for (reopened, n) in cases.into_iter().flatten() {
        let failed = {
            let env = Env::sim();
            let fc = if reopened {
                env.follower_with_records().await.close().await.unwrap();
                env.open().await
            } else {
                let fc = env.replicating_follower().await;
                append(&fc, 1, 0..1).await;
                fc
            };
            env.fs.fail_at(n);
            let result = new_term(&fc, 2).await;
            env.fs.stop_failing();
            let _ = fc.close().await;
            result.err()
        };
        match failed {
            Some(ShardError::ChangeFailed { context, .. }) => contexts.push(context),
            Some(err) => panic!("{n}: {err}"),
            None => {}
        }
    }
    assert!(
        contexts.iter().any(|c| c == "persistent term failed"),
        "{contexts:?}"
    );
}

#[compio::test]
async fn test_follower_controller_new_term_rejects_term_fenced_while_waiting_for_the_lock() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        // The second waits for the first, whose term comes after its own
        let (first, second) = {
            let (first, second) = (fc.clone(), fc.clone());
            let first = spawn(async move { new_term(&first, 3).await });
            let second = spawn(async move { new_term(&second, 2).await });
            (first, second)
        };
        first.await.unwrap().unwrap();
        let err = second.await.unwrap().unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::TermInvalid {
                    term: 2,
                    current: 3
                }
            ),
            "{err}"
        );
        fc.close().await.unwrap();
    })
    .await;
}

/// A truncation that would drop entries that a quorum committed fails, and is
/// logged as a bug of the leader: the log keeps them.
#[compio::test]
async fn test_follower_controller_truncate_fails_below_the_committed_offset() {
    simulate(async |env| {
        let logs = capture_logs();
        let fc = env.replicating_follower().await;
        // The follower holds what the leader committed, and can't apply the first entry of it
        let broken = LogEntry {
            value: vec![0xff],
            ..entry(1, 0)
        };
        let stream = env.append_entries(&fc, 1);
        for (offset, entry) in (0..).zip([broken, entry(1, 1), entry(1, 2)]) {
            let append = Append {
                term: 1,
                entry: entry.into(),
                commit_offset: 1,
                ..Append::default()
            };
            stream.add_request(append).await;
            assert_eq!(stream.get_response().await, offset);
        }
        stream.end().await.unwrap();
        new_term(&fc, 2).await.unwrap();
        let err = truncate(&fc, 2, 0).await.unwrap_err();
        assert!(
            err.to_string().starts_with(
                "failed to truncate wal. truncate-offset: 0 - wal-last-offset: 2: oxia: resource \
                 unavailable; "
            ),
            "{err}"
        );
        assert_eq!(fc.log().await.last_offset(), 2);
        fc.close().await.unwrap();
        let logs = logs.lines("oxia_shard");
        let bug = "Bug: the leader truncates entries that a quorum committed";
        assert!(logs.iter().any(|line| line.contains(bug)), "{logs:#?}");
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_truncate_refuses_below_the_commit_offset() {
    simulate(async |env| {
        env.write_log(1, 0..3).await;
        env.write_db(1, 0..2).await;
        let fc = env.open().await;
        assert_eq!(fc.applied_offset().await, 1);

        new_term(&fc, 2).await.unwrap();
        let err = truncate(&fc, 2, 0).await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::TruncateBelowCommitOffset {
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
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.log().await.last_offset(), 2);
        assert_eq!(truncate(&fc, 2, 1).await.unwrap(), 1);
        assert_eq!(fc.log().await.last_offset(), 1);
        fc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_new_term_reports_the_advertised_commit_offset() {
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
        stream.end().await.unwrap();

        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(res.commit_offset, 1);
        fc.close().await.unwrap();
    })
    .await;
}

/// The commit offset that a leader told a member can be past what the member holds. The member
/// knows it from one term to the next, through a change of the key sorting, even one that fails,
/// and through a failure to lead. Not in the Go tests.
#[compio::test]
async fn test_follower_knows_the_commit_offset_that_its_leader_told_it() {
    on_disk("follower-told", async |env| {
        let fc = follower_told(&env, 5).await;
        for term in [2, 3] {
            let res = new_term(&fc, term).await.unwrap();
            assert_eq!((head(&res), res.commit_offset), ((1, 0), 5));
        }

        let dir = env.databases.dir(NAMESPACE, SHARD);
        env.fs
            .fail_when(move |op, path| op == Op::Lock && path.parent() != Some(&dir));
        let err = new_term_with(&fc, 4, &natural()).await.unwrap_err();
        assert!(
            err.to_string().starts_with("database conversion failed: "),
            "{err}"
        );
        env.fs.heal();
        assert_eq!(
            (fc.settled_role().await, fc.term().await),
            (Role::Fenced, 3)
        );
        assert_eq!(new_term(&fc, 4).await.unwrap().commit_offset, 5);
        let res = new_term_with(&fc, 5, &natural()).await.unwrap();
        assert_eq!((head(&res), res.commit_offset), ((1, 0), 5));

        let too_many = Leadership {
            term: 5,
            replication_factor: 1,
            followers: vec![FollowerHead {
                name: "f1".to_owned(),
                head_entry_id: res.head_entry_id,
                commit_offset: None,
            }],
            ..Leadership::default()
        };
        let err = fc.become_leader(NAMESPACE, too_many).await.unwrap_err();
        assert!(matches!(err, ShardError::TooManyFollowers { .. }), "{err}");
        assert_eq!(new_term(&fc, 6).await.unwrap().commit_offset, 5);
        fc.close().await.unwrap();
    })
    .await;
}

/// A member that led knows only what its own quorum committed, even if it then changes its key
/// sorting. Not in the Go tests.
#[compio::test]
async fn test_follower_forgets_the_commit_offset_that_its_leader_told_it_once_it_leads() {
    on_disk("follower-led", async |env| {
        let fc = follower_told(&env, 5).await;
        new_term(&fc, 2).await.unwrap();
        become_leader(&fc, 2, 1, &[]).await.unwrap();
        let res = new_term_with(&fc, 3, &natural()).await.unwrap();
        assert_eq!((head(&res), res.commit_offset), ((1, 0), 0));
        fc.close().await.unwrap();
    })
    .await;
}

/// So does one that starts over from the snapshot of a leader. Not in the Go tests.
#[compio::test]
async fn test_follower_forgets_the_commit_offset_that_its_leader_told_it_with_a_snapshot() {
    simulate(async |env| {
        let fc = follower_told(&env, 500).await;
        let chunks = env.snapshot_chunks(1).await;
        env.install_snapshot(&fc, &chunks).await.unwrap();
        assert_eq!(new_term(&fc, 2).await.unwrap().commit_offset, 99);
        fc.close().await.unwrap();
    })
    .await;
}

/// A member whose install of a snapshot fails as it replaces what the member had still knows it.
/// Not in the Go tests.
#[compio::test]
async fn test_follower_knows_the_commit_offset_that_its_leader_told_it_after_a_failed_install() {
    on_disk("follower-told-install", async |env| {
        let fc = follower_told(&env, 5).await;
        let chunks = env.snapshot_chunks(1).await;
        env.fs
            .fail_when(|op, path| op == Op::Rename && path.iter().any(|dir| dir == "install"));
        let err = env.install_snapshot(&fc, &chunks).await.unwrap_err();
        assert!(
            err.to_string().starts_with("failed to complete snapshot: "),
            "{err}"
        );
        env.fs.heal();

        // And its log is still there
        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!((head(&res), res.commit_offset), ((1, 0), 5));
        fc.close().await.unwrap();
    })
    .await;
}

/// A follower of term 1 that holds the entry 0, whose leader told it that those up to
/// `commit_offset` are committed.
async fn follower_told<F: Fs + 'static>(env: &Env<F>, commit_offset: i64) -> Fc<F> {
    let fc = env.replicating_follower().await;
    let stream = env.append_entries(&fc, 1);
    stream
        .add_request(add_request(1, 0, &[("a", "0")], INVALID_OFFSET))
        .await;
    assert_eq!(stream.get_response().await, 0);
    stream.add_request(advertisement(commit_offset)).await;
    stream.end().await.unwrap();
    env.eventually(async || fc.applied_offset().await == 0)
        .await;
    fc
}

#[compio::test]
async fn test_follower_duplicate_new_term_in_follower_state() {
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

        let r = new_term(&fc, 1).await.unwrap();
        assert_eq!(head(&r), (1, 0));
        assert!(matches!(stream.join().await, Err(ShardError::StreamEnded)));

        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 1, &[("a", "1"), ("b", "2")], 11))
            .await;
        assert_eq!(stream.get_response().await, 1);
        env.eventually(async || fc.applied_offset().await == 1)
            .await;
        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(ShardError::StreamEnded)));
    })
    .await;
}

#[compio::test]
async fn test_follower_new_term_waits_for_pending_syncs() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);

        stream
            .add_request(add_request(1, 1, &[("a", "1")], INVALID_OFFSET))
            .await;
        env.eventually(async || get_status(&fc).await.unwrap().head_offset == 1)
            .await;
        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(head(&res), (1, 1));
        assert!(matches!(stream.join().await, Err(ShardError::StreamEnded)));
        fc.close().await.unwrap();
    })
    .await;
}

/// A follower refuses the calls of another term, and goes on with the leader that it follows.
/// Not in the Go tests.
#[compio::test]
async fn test_follower_refuses_the_calls_of_another_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 2).await.unwrap();
        truncate(&fc, 2, INVALID_OFFSET).await.unwrap();

        let mut refused = vec![new_term(&fc, 1).await.unwrap_err()];
        for term in [1, 3] {
            refused.push(become_leader(&fc, term, 1, &[]).await.unwrap_err());
        }
        for err in refused {
            assert!(
                matches!(err, ShardError::TermInvalid { current: 2, .. }),
                "{err}"
            );
        }
        assert_eq!(
            (fc.settled_role().await, fc.term().await),
            (Role::Follower, 2)
        );
        fc.close().await.unwrap();
    })
    .await;
}

/// A member that has an entry of the leader of its term follows it: the leader doesn't truncate its
/// log any more. Not in the Go tests.
#[compio::test]
async fn test_follower_refuses_a_truncate_once_it_has_an_entry_of_the_leader() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);
        stream.end().await.unwrap();

        let err = truncate(&fc, 1, INVALID_OFFSET).await.unwrap_err();
        let role = Role::Follower;
        assert!(
            matches!(err, ShardError::RoleInvalid { role: r } if r == role),
            "{err}"
        );
        assert_eq!(fc.log().await.last_offset(), 0);
        fc.close().await.unwrap();
    })
    .await;
}

/// A stream alone makes no follower: the leader still truncates the log of a member whose
/// stream ended before its first entry. A truncation that the member refuses makes none either.
/// Not in the Go tests.
#[compio::test]
async fn test_follower_truncate_after_a_stream_without_entries() {
    simulate(async |env| {
        env.write_log(1, 0..3).await;
        env.write_db(1, 0..2).await;
        let fc = env.open().await;
        new_term(&fc, 2).await.unwrap();
        env.append_entries(&fc, 2).end().await.unwrap();
        assert_eq!(fc.settled_role().await, Role::Fenced);

        let err = truncate(&fc, 3, 1).await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::TermInvalid {
                    term: 3,
                    current: 2
                }
            ),
            "{err}"
        );
        let err = truncate(&fc, 2, 0).await.unwrap_err();
        assert!(
            matches!(err, ShardError::TruncateBelowCommitOffset { .. }),
            "{err}"
        );
        assert_eq!(fc.settled_role().await, Role::Fenced);

        assert_eq!(truncate(&fc, 2, 1).await.unwrap(), 1);
        assert_eq!(fc.settled_role().await, Role::Follower);
        assert_eq!(fc.log().await.last_offset(), 1);
        fc.close().await.unwrap();
    })
    .await;
}
