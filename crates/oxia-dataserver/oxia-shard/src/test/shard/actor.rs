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

//! The tests of the main loop of a shard: what waits and what doesn't, and how it ends.

use std::cell::Cell;
use std::path::Path;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use oxia_db::INVALID_TERM;
use oxia_db::kvstore::tests::{FaultFs, TempDir};
use oxia_db::tests::{CapturedLogs, poll_now, put, puts};
use oxia_rt::{Runtime, yield_now};

use super::*;
use crate::director::tests::new_director;
use crate::leader::tests::{Env, Lc, NAMESPACE, SHARD, become_leader, new_term, simulate, write};
use crate::rpc::LocalClient;
use crate::{Leadership, NewTermConfig, Role, Shard, ShardDirector, ShardWriter};

/// A change goes on to its end without its caller, and so does one that waits for its turn.
#[test]
fn a_change_goes_on_without_its_caller() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        for term in [2, 3] {
            // The caller asks, and goes away
            assert!(poll_now(new_term(&lc, term)).is_pending());
        }
        assert_eq!((lc.role().await, lc.term().await), (Role::Fenced, 3));

        // This one has started, and waits for a client that reads
        become_leader(&lc, 3, 1, &[]).await.unwrap();
        let reading = lc.reading().await.unwrap();
        let mut deleting = Box::pin(lc.delete(NAMESPACE, 3));
        while lc.reading().await.is_ok() {
            assert!(poll_now(deleting.as_mut()).is_pending());
            yield_now().await;
        }
        drop(deleting);
        drop(reading);
        let err = lc.commit_offset().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        assert_eq!(env.open().await.term().await, INVALID_TERM);
    });
}

/// The clients of a leader never notice a change that it refuses.
#[test]
fn a_change_that_is_refused_does_not_interrupt_the_clients() {
    simulate(async |env| {
        let lc = env.leader(2).await;
        let is_done = Cell::new(false);
        let changes = async {
            for refused in [
                new_term(&lc, 1).await.map(drop),
                new_term(&lc, 2).await.map(drop),
                become_leader(&lc, 2, 1, &[]).await,
                lc.truncate(NAMESPACE, 1, 0).await.map(drop),
                lc.delete(NAMESPACE, 1).await,
            ] {
                refused.unwrap_err();
            }
            is_done.set(true);
        };
        let clients = async {
            let mut calls = 0;
            while !is_done.get() {
                lc.reading().await.unwrap();
                drop(lc.write(puts(vec![put("a", "v")])).await.unwrap());
                calls += 1;
                yield_now().await;
            }
            assert!(calls > 5, "{calls}");
        };
        tokio::join!(changes, clients);
        write(&lc, "b").await.unwrap();
        lc.close().await.unwrap();
    });
}

/// A leader that ends doesn't say that it leads: a coordinator that checks the shard would take it
/// for a healthy one.
#[test]
fn the_status_of_a_leader_that_ends_is_not_a_leaders() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        let reading = lc.reading().await.unwrap();
        // It converts the database, which waits for the reader
        let config = NewTermConfig {
            key_sorting: Some(Encoder::Natural),
            ..NewTermConfig::default()
        };
        let fencing = env.runtime.spawn({
            let lc = Rc::clone(&lc);
            async move { lc.new_term(NAMESPACE, 2, Some(config)).await }
        });
        env.eventually(async || lc.reading().await.is_err()).await;
        let status = lc.get_status().await.unwrap();
        assert_eq!((status.role, status.term), (Role::Fenced, 1));
        assert_eq!((status.head_offset, status.commit_offset), (0, 0));
        assert!(status.stats.is_none(), "it holds up the database");

        drop(reading);
        // The disk of these tests renames no directory
        let err = fencing.await.unwrap_err();
        assert!(matches!(err, ShardError::Unavailable { .. }), "{err}");
        lc.close().await.unwrap();
    });
}

/// Whoever hears the answer of a change finds the shard in its next role, before any other task
/// runs.
#[test]
fn a_client_that_comes_right_after_the_answer_finds_the_next_role() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        assert!(matches!(poll_now(lc.reading()), Poll::Ready(Ok(_))));
        let written = poll_now(lc.write(puts(vec![put("a", "a")])));
        let Poll::Ready(Ok(answer)) = written else {
            panic!("{written:?}");
        };
        answer.await.unwrap();

        new_term(&lc, 2).await.unwrap();
        let refused = poll_now(lc.reading());
        let role = Role::Fenced;
        assert!(
            matches!(refused, Poll::Ready(Err(ShardError::NotLeader { role: r })) if r == role)
        );
        lc.close().await.unwrap();
    });
}

/// The caller of a change logs its failure. Once they are gone nobody hears of it, so the shard logs
/// it, as they would.
#[test]
fn the_failure_of_a_change_whose_caller_is_gone_is_logged() {
    let logs = CapturedLogs::new(tracing::Level::WARN);
    simulate(async |env| {
        let lc = uncommitted(&env).await;
        {
            // No other member holds its entry
            let mut electing = pin!(become_leader(&lc, 2, 2, &[]));
            assert!(poll_now(electing.as_mut()).is_pending());
        }
        // It ends without its caller, and before the next one
        become_leader(&lc, 1, 1, &[]).await.unwrap_err();
        assert_eq!(lc.role().await, Role::Fenced);
        lc.close().await.unwrap();
    });
    let logged = logs.lines("BecomeLeader failed");
    assert_eq!(logged.len(), 1, "{logged:?}");
    let failure = format!("shard={SHARD} term=2 error=context canceled");
    assert!(logged[0].contains(&failure), "{logged:?}");
}

/// Each call that opens a shard hears why its files don't open, and the next one tries again.
#[test]
fn a_call_hears_why_the_files_of_the_shard_do_not_open() {
    simulate(async |env| {
        let (lc, namespace) = (env.shard(), "../escaped");
        let stream = || LocalClient::open(1);
        let (_first, requests, replies) = stream();
        let replicated = lc.append_entries(namespace, 1, requests, replies);
        let replicated = replicated.await;
        let (_second, requests, replies) = stream();
        let installed = lc.install_snapshot(namespace, 1, requests, replies);
        let installed = installed.await;
        for refused in [
            lc.open(namespace, None).await.map(drop),
            lc.new_term(namespace, 1, None).await.map(drop),
            lc.become_leader(namespace, Leadership::default()).await,
            lc.truncate(namespace, 1, 0).await.map(drop),
            replicated,
            installed,
            lc.delete(namespace, 1).await,
        ] {
            let err = refused.unwrap_err();
            assert!(err.to_string().contains("invalid path"), "{err}");
        }
        new_term(&lc, 1).await.unwrap();
        lc.close().await.unwrap();
    });
}

/// A shard that closes while its files open waits for them, whether they open or not, and the call
/// that opened it doesn't start.
#[test]
fn a_shard_closes_while_its_files_open() {
    let mut refused = 0;
    for (fails, turns) in [false, true]
        .iter()
        .flat_map(|&f| (0..8).map(move |t| (f, t)))
    {
        simulate(async |env| {
            if fails {
                // A file where the directory of the log goes
                let shards = env.wal_dir.0.join(NAMESPACE);
                std::fs::create_dir_all(&shards).unwrap();
                std::fs::write(shards.join(format!("shard-{SHARD}")), b"").unwrap();
            }
            let lc = env.shard();
            let opening = env.runtime.spawn({
                let lc = Rc::clone(&lc);
                async move { lc.open(NAMESPACE, None).await }
            });
            for _ in 0..turns {
                yield_now().await;
            }
            lc.close().await.unwrap();
            match opening.await {
                Err(ShardError::Closed) => refused += 1,
                opened => assert_eq!(opened.is_err(), fails, "{opened:?}"),
            }
        });
    }
    assert!(refused > 0);
}

/// A shard closes its files once its last handle goes, as no one is left to close it.
#[test]
fn a_shard_closes_with_its_last_handle() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let db = lc.db().await.unwrap().downgrade();
        let last = Rc::clone(&lc);
        drop(lc);
        write(&last, "a").await.unwrap();
        assert!(db.upgrade().is_some());
        drop(last);
        env.eventually(async || db.upgrade().is_none()).await;

        let lc = env.open().await;
        assert_eq!((lc.term().await, lc.applied_offset().await), (1, 0));
        lc.close().await.unwrap();
    });
}

/// A task that panics, which ends the run of its slot, doesn't hold up the shard: the server waits
/// for its close. The shard has a runtime of its own here, as the test would end with that of
/// [`simulate`].
#[test]
fn a_change_that_panics_does_not_hold_up_the_close() {
    simulate(async |env| {
        let (fs, dir) = (FaultFs::default(), TempDir::new("panics"));
        let director = new_director(fs.clone(), Runtime::compio(), &dir.0, &env.wal_dir.0);
        let sd = director.get_or_create(SHARD).unwrap();
        let has_panicked = Cell::new(false);
        fs.fail_when(move |_, _| {
            assert!(has_panicked.replace(true), "the file system");
            false
        });
        // The files that it opened went with it: the shard opens them again
        sd.open(NAMESPACE, None).await.unwrap();
        let closed = oxia_rt::timeout(Duration::from_secs(10), sd.close()).await;
        closed.expect("it waits for the task").unwrap();
    });
}

/// A task of a role that panics takes what the role lent it, here the database: the shard doesn't
/// say that it closed its files.
#[test]
fn a_shard_whose_replica_panicked_fails_to_close() {
    struct Panics;
    impl Wake for Panics {
        fn wake(self: Arc<Self>) {
            panic!("the client that waits for the answer");
        }
    }
    simulate(async |mut env| {
        env.runtime = Runtime::compio();
        let lc = env.leader(1).await;
        let mut written = pin!(lc.write(puts(vec![put("a", "a")])).await.unwrap());
        let waker = Waker::from(Arc::new(Panics));
        let answered = written.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(answered.is_pending());
        env.eventually(async || lc.applied_offset().await == 0)
            .await;

        let closed = oxia_rt::timeout(Duration::from_secs(10), lc.close()).await;
        let err = closed.expect("it waits for the task").unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        lc.close().await.unwrap();
    });
}

/// A checkpoint goes on without its caller, wherever that waits as they go away: it flushes the
/// database, which may never open again if a flush is cut. Its files go then, as nobody has them.
#[test]
fn a_checkpoint_ends_without_its_caller() {
    for n in 1.. {
        let has_ended = simulate(async |env| {
            let lc = env.leader(1).await;
            write(&lc, "a").await.unwrap();
            let pauses_at = env.fs.ops() + n;
            env.fs.pause_at(n);
            let taken = {
                let mut taking = pin!(lc.checkpoint());
                loop {
                    match poll_now(taking.as_mut()) {
                        Poll::Ready(taken) => break Some(taken.unwrap()),
                        Poll::Pending if env.fs.ops() + 1 == pauses_at => break None,
                        Poll::Pending => yield_now().await,
                    }
                }
            };
            let has_ended = taken.is_some();
            if let Some(taken) = taken {
                taken.snapshot.close().await.unwrap();
            }

            write(&lc, "b").await.unwrap();
            lc.close().await.unwrap();
            let files = format!("data/snapshots/shard-{SHARD}/snapshot-1");
            let left = env.fs.list(Path::new(&files)).await.unwrap();
            assert!(left.is_empty(), "{n}: {left:?}");
            let lc = env.cold().open().await;
            assert_eq!(lc.applied_offset().await, 1, "{n}");
            lc.close().await.unwrap();
            has_ended
        });
        if has_ended {
            assert!(n > 1, "it never waits");
            break;
        }
    }
}

/// Every shard of a server has the future of its actor, all the time: those of the changes, that of
/// its close, and what the shard has in its role, are apart.
#[test]
fn the_future_of_the_actor_is_small() {
    simulate(async |env| {
        let config = Rc::new(env.config());
        let (_calls, to_take) = mpsc::unbounded_channel();
        let (published, ctx) = (Rc::default(), CancellationToken::new());
        let actor = Actor::new(1, config, published, ctx, to_take);
        let size = size_of_val(&actor.run());
        assert!(size <= 512, "{size}");
    });
}

/// A shard fenced in term 2, whose log ends with an entry of term 1 that no follower acknowledged.
async fn uncommitted(env: &Env) -> Rc<Lc> {
    let lc = env.open().await;
    new_term(&lc, 1).await.unwrap();
    become_leader(&lc, 1, 2, &[]).await.unwrap();
    let written = lc.write(puts(vec![put("a", "a")])).await.unwrap();
    new_term(&lc, 2).await.unwrap();
    let err = written.await.unwrap_err();
    assert!(matches!(err, ShardError::NotApplied { offset: 0 }), "{err}");
    lc
}
