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

//! The tests of a shard's close, and of the calls to a closed shard.

use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use oxia_ds_db::tests::{CapturedLogs, poll_now, put, puts};
use oxia_key::compare::Encoder;

use crate::director::tests::{follow_with_entry, lead, simulate};
use crate::error::ShardError;
use crate::tests::called;
use crate::{NewTermConfig, Role, ShardControl, ShardDirector, ShardReplication, ShardRole};

#[compio::test]
async fn test_shards_director_get_or_create_follower_after_close() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close().await;

        let err = sd.new_term(Some(1), None).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = sd.truncate(1, 0).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
}

/// A shard that fails to close is closed all the same.
#[compio::test]
async fn test_shards_director_close_when_the_database_fails_to_close() {
    for leading in [true, false] {
        let logs = CapturedLogs::new(tracing::Level::ERROR);
        for n in 1..=40 {
            simulate(async |env| {
                let sd = if leading {
                    let sd = lead(&env, 1, 1, None).await;
                    sd.write_and_wait(puts(vec![put("k", "v")])).await.unwrap();
                    sd
                } else {
                    let sd = env.shard(1);
                    sd.new_term(Some(1), None).await.unwrap();
                    sd
                };
                let fs = env.fs.clone();
                fs.fail_at(n);
                sd.close().await;
                fs.stop_failing();
                let err = sd.get_status().await.unwrap_err();
                assert!(matches!(err, ShardError::Closed), "{err}");
            })
            .await;
        }
        let failures = logs.lines("Closed the shard with error");
        assert!(!failures.is_empty() || !leading, "no close failed");
    }
}

/// A shard with an entry in its log that fails to close is logged, and is
/// closed all the same.
#[compio::test]
async fn test_shards_director_close_logs_the_shard_that_fails_to_close() {
    let logs = CapturedLogs::new(tracing::Level::ERROR);
    simulate(async |env| {
        let sd = env.shard(1);
        follow_with_entry(&sd).await;
        sd.close_log().await;

        sd.close().await;
        // It says so once
        sd.close().await;
        let err = sd.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
    let logged = logs.lines("Closed the shard with error");
    assert_eq!(logged.len(), 1, "{logged:?}");
}

/// The director's close goes on also while a change still runs, behind which the shard closes. The next close
/// waits for that.
#[compio::test]
async fn a_close_of_the_director_that_was_dropped_behind_a_change_closes_the_files() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.new_term(Some(1), None).await.unwrap();
        let reading = sd.db().await.unwrap();
        let (weak, wal) = (reading.downgrade(), sd.wal().await);
        // It converts the database, which waits for the reader
        let config = NewTermConfig {
            key_sorting: Some(Encoder::Natural),
            ..NewTermConfig::default()
        };
        let mut fencing = called(&sd, async move |sd| {
            sd.new_term(Some(2), Some(config)).await
        });
        wait_until_closed(&wal).await;
        assert!(poll_now(&mut fencing).is_pending());
        assert!(poll_now(pin!(env.director.close())).is_pending());
        drop(reading);
        // The disk of these tests renames no directory: the conversion fails or not
        let _ = fencing.await;
        env.director.close().await;
        assert!(weak.upgrade().is_none());
        assert!(!sd.settle().await, "its files are open");
    })
    .await;
}

/// A server that is dropped without its close, as by a panic or a simulated crash, drops its director: the
/// shards refuse their calls at once. Their files go with their last handles and tasks, and they count no more as
/// leaders then. A handle that is dropped before that ends nothing.
#[compio::test]
async fn a_director_that_is_dropped_gives_back_the_files_of_its_shards() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let leaders = sd.inner.context.config.leaders.clone();
        drop(sd);
        let sd = env.director.get(1).unwrap();
        sd.write_and_wait(puts(vec![put("k", "v")])).await.unwrap();
        assert_eq!(leaders.get(), 1);
        let db = sd.db().await.unwrap().downgrade();
        assert!(db.upgrade().is_some());

        drop(env);
        for err in [
            sd.reading().await.unwrap_err(),
            sd.new_term(Some(2), None).await.unwrap_err(),
            sd.get_status().await.unwrap_err(),
        ] {
            assert!(matches!(err, ShardError::Closed), "{err}");
        }
        let shard = Rc::downgrade(&sd.inner);
        drop(sd);
        wait_until(|| db.upgrade().is_none() && shard.strong_count() == 0).await;
        assert_eq!(leaders.get(), 0);
    })
    .await;
}

/// A shard that is dropped without a close, whatever its role, goes with its last handle, though its director goes
/// on: its state and the parts of that have its context, and give back the database as it ends.
#[compio::test]
async fn a_shard_that_is_dropped_without_a_close_is_freed() {
    for role in [Role::NotMember, Role::Fenced, Role::Follower, Role::Leader] {
        simulate(async |env| {
            let sd = if role == Role::Leader {
                let sd = lead(&env, 1, 1, None).await;
                sd.write_and_wait(puts(vec![put("k", "v")])).await.unwrap();
                sd
            } else {
                env.shard(1)
            };
            match role {
                Role::NotMember => drop(sd.open(None).await.unwrap()),
                Role::Fenced => drop(sd.new_term(Some(1), None).await.unwrap()),
                Role::Follower => follow_with_entry(&sd).await,
                Role::Leader => {}
            }
            assert_eq!(sd.role(), role);
            let db = sd.db().await.unwrap().downgrade();
            let (shard, context) = (Rc::downgrade(&sd.inner), Rc::downgrade(&sd.inner.context));

            env.director.remove(1);
            drop(sd);
            assert_eq!(shard.strong_count(), 0, "{role:?}");
            assert_eq!(env.director.leaders(), 0);
            wait_until(|| db.upgrade().is_none() && context.strong_count() == 0).await;
        })
        .await;
    }
}

/// The director's close goes on with every shard once its caller is gone, as the slot drops its shutdown after a
/// grace, also with one that waits for a reader. The next close waits for that one.
#[compio::test]
async fn a_close_of_the_director_goes_on_without_its_caller() {
    simulate(async |env| {
        let (first, second) = (lead(&env, 1, 1, None).await, lead(&env, 2, 1, None).await);
        let reading = first.db().await.unwrap();
        let first = reading.downgrade();
        let second = second.db().await.unwrap().downgrade();
        assert!(poll_now(pin!(env.director.close())).is_pending());
        wait_until(|| second.upgrade().is_none()).await;
        assert!(first.upgrade().is_some());

        let mut again = pin!(env.director.close());
        let closed = oxia_rt::timeout(Duration::from_millis(50), again.as_mut()).await;
        closed.expect_err("it doesn't wait for the reader");
        drop(reading);
        again.await;
        assert!(first.upgrade().is_none());
        assert_eq!(env.director.leaders(), 0);
    })
    .await;
}

/// The shards of a director that is dropped while they close, wherever they are, still close their files, and
/// count once.
#[compio::test]
async fn a_director_that_is_dropped_as_its_shards_close_leaves_nothing() {
    for turns in 0..30 {
        simulate(async |env| {
            let (sd, other) = (lead(&env, 1, 1, None).await, lead(&env, 2, 1, None).await);
            sd.write_and_wait(puts(vec![put("k", "v")])).await.unwrap();
            let leaders = sd.inner.context.config.leaders.clone();
            let shards = [&sd, &other].map(|shard| Rc::downgrade(&shard.inner));
            let reading = sd.db().await.unwrap();
            let db = reading.downgrade();
            drop((sd, other));
            assert!(poll_now(pin!(env.director.close())).is_pending());
            for _ in 0..turns {
                oxia_rt::yield_now().await;
            }

            drop(env);
            drop(reading);
            wait_until(|| shards.iter().all(|shard| shard.strong_count() == 0)).await;
            assert!(db.upgrade().is_none(), "{turns}");
            assert_eq!(leaders.get(), 0, "{turns}");
        })
        .await;
    }
}

/// So does one that is dropped while a change of a shard runs, which goes on to its next state by itself.
#[compio::test]
async fn a_director_that_is_dropped_as_a_shard_changes_leaves_nothing() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let using = sd.db().await.unwrap();
        let (db, shard) = (using.downgrade(), Rc::downgrade(&sd.inner));
        let leaders = sd.inner.context.config.leaders.clone();
        let wal = sd.wal().await;
        // It converts the database, which waits for whoever uses it
        let config = NewTermConfig {
            key_sorting: Some(Encoder::Natural),
            ..NewTermConfig::default()
        };
        let mut fencing = called(&sd, async move |sd| {
            sd.new_term(Some(2), Some(config)).await
        });
        drop(sd);
        wait_until_closed(&wal).await;
        assert!(poll_now(&mut fencing).is_pending());

        drop(env);
        drop(using);
        // Whether the conversion fails or not
        let _ = fencing.await;
        wait_until(|| db.upgrade().is_none() && shard.strong_count() == 0).await;
        assert_eq!(leaders.get(), 0);
    })
    .await;
}

/// Waits until a change of the shard has closed its log, `wal`. The database is next, which waits for its readers.
async fn wait_until_closed(wal: &fanwal::Log) {
    let closing = async {
        // To trim nothing changes nothing
        while !matches!(wal.trim(0).await, Err(fanwal::Error::Closed)) {
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
    };
    let closed = oxia_rt::timeout(Duration::from_secs(5), closing).await;
    closed.expect("the change doesn't close the files");
}

/// Waits until `done`, which the tasks of the shards come to by themselves.
async fn wait_until(done: impl Fn() -> bool) {
    let waiting = async {
        while !done() {
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
    };
    let ended = oxia_rt::timeout(Duration::from_secs(5), waiting).await;
    ended.expect("something of the shards stays");
}

/// A call that goes on with the state of the shard keeps its files open no longer than the close, or the deletion,
/// takes.
#[compio::test]
async fn a_state_that_a_call_holds_has_no_file_once_the_shard_is_closed() {
    for deletes in [false, true] {
        simulate(async |env| {
            let sd = lead(&env, 1, 1, None).await;
            let held = sd.current().unwrap();
            let db = sd.db().await.unwrap().downgrade();
            if deletes {
                sd.delete(1).await.unwrap();
            } else {
                sd.close().await;
            }
            assert!(db.upgrade().is_none());
            assert_eq!(env.director.leaders(), 0);
            drop(held);
        })
        .await;
    }
}
