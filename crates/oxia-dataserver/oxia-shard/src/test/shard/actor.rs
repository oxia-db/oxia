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
use std::task::Poll;
use std::time::Duration;

use oxia_db::kvstore::tests::{FaultFs, TempDir};
use oxia_db::tests::{CapturedLogs, poll_now};
use oxia_rt::{Runtime, yield_now};

use super::*;
use crate::director::tests::{INVALID_NAMESPACE, NAMESPACE, new_director, simulate, simulate_once};
use crate::rpc::LocalClient;
use crate::{Role, Shard, ShardDirector};

const SHARD: i64 = 1;

/// A change goes on to its end without its caller, and so does one that waits for its turn.
#[test]
fn a_change_goes_on_without_its_caller() {
    simulate(async |env| {
        let sd = env.shard(SHARD);
        for term in [1, 2] {
            // The caller asks, and goes away
            let mut asking = pin!(sd.new_term(NAMESPACE, term, None));
            assert!(poll_now(asking.as_mut()).is_pending());
        }
        assert_eq!((sd.role().await, sd.term().await), (Role::Fenced, 2));
        sd.close().await.unwrap();
    });
}

/// The caller of a change logs its failure. Once they are gone nobody hears of it, so the shard logs
/// it, as they would.
#[test]
fn the_failure_of_a_change_whose_caller_is_gone_is_logged() {
    let logs = CapturedLogs::new(tracing::Level::WARN);
    simulate(async |env| {
        let sd = env.shard(SHARD);
        {
            let mut opening = pin!(sd.open(INVALID_NAMESPACE, None));
            assert!(poll_now(opening.as_mut()).is_pending());
        }
        // It ends without its caller, and before the next one
        sd.open(NAMESPACE, None).await.unwrap();
        sd.close().await.unwrap();
    });
    let logged = logs.lines("Open failed");
    assert_eq!(logged.len(), 1, "{logged:?}");
    let failure = format!("shard={SHARD} term=-1 error=");
    assert!(logged[0].contains(&failure), "{logged:?}");
}

/// Each call that opens a shard hears why its files don't open, and the next one tries again.
#[test]
fn a_call_hears_why_the_files_of_the_shard_do_not_open() {
    simulate(async |env| {
        let sd = env.shard(SHARD);
        let (_leader, requests, replies) = LocalClient::open(1);
        let replicated = sd.append_entries(INVALID_NAMESPACE, 1, requests, replies);
        let replicated = replicated.await;
        let (_leader, requests, replies) = LocalClient::open(1);
        let installed = sd.install_snapshot(INVALID_NAMESPACE, 1, requests, replies);
        let installed = installed.await;
        for refused in [
            sd.open(INVALID_NAMESPACE, None).await.map(drop),
            sd.new_term(INVALID_NAMESPACE, 1, None).await.map(drop),
            sd.truncate(INVALID_NAMESPACE, 1, 0).await.map(drop),
            replicated,
            installed,
            sd.delete(INVALID_NAMESPACE, 1).await,
        ] {
            let err = refused.unwrap_err();
            assert!(err.to_string().contains("invalid path"), "{err}");
        }
        sd.new_term(NAMESPACE, 1, None).await.unwrap();
        sd.close().await.unwrap();
    });
}

/// A shard that closes while its files open waits for them, whether they open or not, and the call
/// that opened it doesn't start.
#[test]
fn a_shard_closes_while_its_files_open() {
    let refused = Cell::new(0);
    for (fails, turns) in [false, true]
        .iter()
        .flat_map(|&f| (0..8).map(move |t| (f, t)))
    {
        simulate_once(async |env| {
            if fails {
                // A file where the directory of the log goes
                let shards = env.wal_dir.0.join(NAMESPACE);
                std::fs::create_dir_all(&shards).unwrap();
                std::fs::write(shards.join(format!("shard-{SHARD}")), b"").unwrap();
            }
            let sd = env.shard(SHARD);
            let opening = env.director.runtime().spawn({
                let sd = Rc::clone(&sd);
                async move { sd.open(NAMESPACE, None).await }
            });
            for _ in 0..turns {
                yield_now().await;
            }
            sd.close().await.unwrap();
            match opening.await {
                Err(ShardError::Closed) => refused.set(refused.get() + 1),
                opened => assert_eq!(opened.is_err(), fails, "{opened:?}"),
            }
        });
    }
    assert!(refused.get() > 0);
}

/// A shard closes its files once its last handle goes, as no one is left to close it.
#[test]
fn a_shard_closes_with_its_last_handle() {
    simulate(async |env| {
        let sd = env.shard(SHARD);
        sd.open(NAMESPACE, None).await.unwrap();
        let db = sd.db().await.unwrap().downgrade();
        let last = Rc::clone(&sd);
        env.director.remove(SHARD);
        drop(sd);
        last.commit_offset().await.unwrap();
        assert!(db.upgrade().is_some());
        drop(last);
        while db.upgrade().is_some() {
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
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

/// A checkpoint goes on without its caller, wherever that waits as they go away: it flushes the
/// database, which may never open again if a flush is cut. Its files go then, as nobody has them.
#[test]
fn a_checkpoint_ends_without_its_caller() {
    let has_ended = Cell::new(false);
    for n in 1.. {
        simulate_once(async |env| {
            let sd = env.shard(SHARD);
            sd.new_term(NAMESPACE, 1, None).await.unwrap();
            let pauses_at = env.fs.ops() + n;
            env.fs.pause_at(n);
            let taken = {
                let mut taking = pin!(sd.checkpoint());
                loop {
                    match poll_now(taking.as_mut()) {
                        Poll::Ready(taken) => break Some(taken.unwrap()),
                        Poll::Pending if env.fs.ops() + 1 == pauses_at => break None,
                        Poll::Pending => yield_now().await,
                    }
                }
            };
            has_ended.set(taken.is_some());
            if let Some(taken) = taken {
                taken.snapshot.close().await.unwrap();
            }

            sd.new_term(NAMESPACE, 2, None).await.unwrap();
            sd.close().await.unwrap();
            let files = format!("data/snapshots/shard-{SHARD}/snapshot-1");
            let left = env.fs.list(Path::new(&files)).await.unwrap();
            assert!(left.is_empty(), "{n}: {left:?}");
            let sd = env.shard(SHARD);
            assert_eq!(sd.open(NAMESPACE, None).await.unwrap(), 2, "{n}");
            sd.close().await.unwrap();
        });
        if has_ended.get() {
            assert!(n > 1, "it never waits");
            break;
        }
    }
}
