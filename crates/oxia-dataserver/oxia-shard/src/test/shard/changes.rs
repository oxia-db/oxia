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

//! The tests of the changes of a shard: what waits and what doesn't, and how they end.

use std::path::PathBuf;
use std::time::Duration;

use oxia_db::tests::{CapturedLogs, poll_now};
use oxia_rt::{spawn, yield_now};

use crate::shard::*;

use crate::ShardControl;
use crate::state::leader::tests::{Env, NAMESPACE, SHARD, simulate};

/// A shard that closes while its files open waits for them, whether they open or not, and the call
/// that opened it doesn't start.
#[compio::test]
async fn a_shard_closes_while_its_files_open() {
    let mut refused = 0;
    for (fails, turns) in [false, true]
        .iter()
        .flat_map(|&f| (0..8).map(move |t| (f, t)))
    {
        simulate(async |env| {
            if fails {
                block_log(&env);
            }
            let lc = env.shard();
            let opening = spawn({
                let lc = lc.clone();
                async move { lc.open(None).await }
            });
            for _ in 0..turns {
                yield_now().await;
            }
            let is_open = lc.status().is_ok();
            lc.close().await;
            match opening.await.unwrap() {
                Err(ShardError::Closed) => refused += 1,
                Err(_) => assert!(fails),
                Ok(_) => assert!(is_open, "it starts on a shard that closes"),
            }
        })
        .await;
    }
    assert!(refused > 0);
}

/// Puts a file where the directory of the log goes, which then doesn't open.
fn block_log(env: &Env) -> PathBuf {
    let shards = env.wal_dir.0.join(NAMESPACE);
    std::fs::create_dir_all(&shards).unwrap();
    let file = shards.join(format!("shard-{SHARD}"));
    std::fs::write(&file, b"").unwrap();
    file
}

/// A change that has started goes on to its end without its caller. One that waits for its turn never
/// starts: it waits in the call, and nothing of the shard has it.
#[compio::test]
async fn a_change_that_has_started_goes_on_without_its_caller() {
    simulate(async |env| {
        let lc = env.shard();
        lc.new_term(Some(1), None).await.unwrap();
        for term in [2, 3] {
            // The caller asks, and goes away: the second one while the first has the turn
            assert!(poll_now(lc.new_term(Some(term), None)).is_pending());
        }
        assert_eq!(
            (lc.settled_role().await, lc.term().await),
            (Role::Fenced, 2)
        );
        lc.close().await;
    })
    .await;
}

/// A change that panics, which ends the run of its slot, leaves the shard without its files, and doesn't hold
/// up its close: the server waits for it.
#[compio::test]
async fn a_change_that_panics_does_not_hold_up_the_close() {
    simulate(async |env| {
        let lc = env.shard();
        lc.new_term(Some(1), None).await.unwrap();
        let turn = lc.turn().await.unwrap();
        let panicked = lc.run(turn, "Test", 1, async |_, _| panic!("the change"));
        let err: Result<(), _> = panicked.await;
        assert!(matches!(err, Err(ShardError::Closed)), "{err:?}");

        // The files went with it
        let err = lc.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        let closed = oxia_rt::timeout(Duration::from_secs(10), lc.close()).await;
        closed.expect("it waits for the change");
    })
    .await;
}

/// The caller of a change logs its failure. Once they are gone nobody hears of it, so the shard logs
/// it, as they would.
#[compio::test]
async fn the_failure_of_a_change_whose_caller_is_gone_is_logged() {
    let logs = CapturedLogs::new(tracing::Level::WARN);
    simulate(async |env| {
        let lc = env.shard();
        let turn = lc.turn().await.unwrap();
        let failing = lc.run(turn, "Test", 2, async |_, _| {
            Err::<(), _>(ShardError::Cancelled)
        });
        assert!(poll_now(failing).is_pending());
        lc.settle().await;
        lc.close().await;
    })
    .await;
    let logged = logs.lines("Test failed");
    assert_eq!(logged.len(), 1, "{logged:?}");
    let failure = format!("shard={SHARD} term=2 error=context canceled");
    assert!(logged[0].contains(&failure), "{logged:?}");
}

/// Two calls that find the files closed open them once: the second has its turn, and nothing to do.
#[compio::test]
async fn two_calls_at_once_open_the_files_once() {
    simulate(async |env| {
        let lc = env.shard();
        let (first, second) = tokio::join!(lc.ensure_open(None), lc.ensure_open(None));
        first.unwrap();
        second.unwrap();
        assert_eq!(lc.settled_role().await, Role::NotMember);
        lc.close().await;
    })
    .await;
}
