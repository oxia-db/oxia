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

//! The tests of this member's copy of a shard.

use std::path::PathBuf;
use std::time::Duration;

use oxia_db::tests::{put, puts, write_entry};
use oxia_rt::Runtime;

use super::*;
use crate::files::Files;
use crate::files::tests::open_in;
use crate::log::tests::{append_all, run};

/// The files stay open from one role to the next. The next task goes on after the last entry
/// applied, and between the two nothing applies what is committed.
#[test]
fn test_replica_goes_on_with_its_files_once_started_again() {
    run("restarted", async |runtime: Runtime, dir: PathBuf| {
        let Files { log, replica } = open_in(runtime, &dir, 0).await;
        let entries = (0..4).map(|o| write_entry(o, puts(vec![put("k", o.to_string())])));
        append_all(log.wal(), entries).await;
        let mut replica = started(replica);
        log.offsets().set_commit(1);
        applied_up_to(&replica, 1).await;
        replica.stop().await;

        log.offsets().set_commit(3);
        oxia_rt::sleep(Duration::from_millis(50)).await;
        assert_eq!(replica.reader().applied_offset(), 1);

        let mut replica = started(replica);
        applied_up_to(&replica, 3).await;
        replica.stop().await;
        // It is the same log, as the roles left it
        assert_eq!(replica.log().last_offset(), 3);
        assert_eq!(log.offsets().applied_offset(), 3);
        Files { log, replica }.close().await.unwrap();
    });
}

/// The task has handles of its own, which go with it as it ends: a replica that is stopped has the
/// only handle on its database, and one that closes stops its task first.
#[test]
fn test_replica_stop_drops_the_handles_of_its_task() {
    run("handles", async |runtime: Runtime, dir: PathBuf| {
        let Files { log, mut replica } = open_in(runtime, &dir, 0).await;
        for _ in 0..2 {
            replica = started(replica);
            assert_eq!(
                format!("{:?}", replica.reader()),
                "DbReader { handles: 2, .. }"
            );
            replica.stop().await;
            assert_eq!(
                format!("{:?}", replica.reader()),
                "DbReader { handles: 1, .. }"
            );
        }
        // There is nothing to stop any more
        replica.stop().await;

        let replica = started(replica);
        let closed = Files { log, replica }.close();
        let closed = oxia_rt::timeout(Duration::from_secs(10), closed).await;
        closed.expect("the task holds the database").unwrap();
    });
}

/// One task at a time has the database: one that starts while another runs goes on once that one
/// ended, after the entry that it applied last.
#[test]
fn test_replica_start_ends_the_task_before() {
    run("started-twice", async |runtime: Runtime, dir: PathBuf| {
        let Files { log, replica } = open_in(runtime, &dir, 0).await;
        let entries = (0..4).map(|o| write_entry(o, puts(vec![put("k", o.to_string())])));
        append_all(log.wal(), entries).await;
        let first = started(replica);
        log.offsets().set_commit(1);
        applied_up_to(&first, 1).await;

        let mut second = started(first);
        log.offsets().set_commit(3);
        applied_up_to(&second, 3).await;

        // A change of the replica itself waits for the task too
        second.set_term(2, None).await.unwrap();
        assert_eq!(second.reader().term().number, 2);
        let handles = format!("{:?}", second.reader());
        assert_eq!(handles, "DbReader { handles: 1, .. }");
        let replica = second;
        Files { log, replica }.close().await.unwrap();
    });
}

/// `replica`, whose task applies what is committed.
pub(crate) fn started<F: Fs + 'static, R: 'static>(replica: Replica<F, R>) -> Replica<F, R> {
    let applying = Applying::new(&replica);
    replica.start(CancellationToken::new(), applying)
}

/// Waits until `replica` applied the entries up to `offset`.
async fn applied_up_to<F: Fs + 'static, R: 'static>(replica: &Replica<F, R>, offset: i64) {
    for _ in 0..1000 {
        if replica.reader().applied_offset() == offset {
            return;
        }
        oxia_rt::sleep(Duration::from_millis(10)).await;
    }
    panic!("the entry {offset} is not applied");
}
