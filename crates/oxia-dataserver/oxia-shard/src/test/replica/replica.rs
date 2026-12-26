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

//! The tests of this member's copy of a shard, and the replicas that the tests of a shard's parts
//! run on.

use std::path::{Path, PathBuf};
use std::time::Duration;

use oxia_db::Factory;
use oxia_db::tests::{put, puts, write_entry};
use oxia_rt::Runtime;
use roble::sim::SimFs;

use super::*;
use crate::replica::tests::{
    NAMESPACE, SEGMENT_SIZE, append_all, databases, log_buffer, log_config_with, run,
};
use crate::rpc::tests::FakeReplicationRpc;
use crate::{DirectorConfig, LogConfig};

/// The copy of `shard` that a member has in term 1, which no role applies yet: a log in
/// `log_config`, and a new database on `fs`. The member calls the others through `rpc`.
pub(crate) async fn open_replica(
    runtime: Runtime,
    fs: SimFs,
    log_config: LogConfig,
    rpc: Rc<FakeReplicationRpc>,
    shard: i64,
) -> Replica<SimFs, FakeReplicationRpc> {
    let databases = databases(fs, runtime.clone(), "data");
    open_on(databases, runtime, log_config, rpc, shard).await
}

/// As [`open_replica`], with a database of `databases`.
pub(crate) async fn open_on(
    databases: Rc<Factory<SimFs>>,
    runtime: Runtime,
    log_config: LogConfig,
    rpc: Rc<FakeReplicationRpc>,
    shard: i64,
) -> Replica<SimFs, FakeReplicationRpc> {
    let config = DirectorConfig {
        databases,
        runtime,
        log_config,
        log_buffer: log_buffer(),
        rpc,
        checksum_interval: None,
    };
    let ctx = CancellationToken::new();
    let env = ShardEnv::new(NAMESPACE, shard, Rc::new(config), ctx, Rc::default());
    let opened = Replica::open(Rc::new(env), Some(Encoder::Hierarchical)).await;
    let mut replica = opened.unwrap();
    replica.term.number = 1;
    replica
}

/// The copy of `shard` that a member has, with its log in `dir`.
pub(crate) async fn open_in(
    runtime: Runtime,
    dir: &Path,
    shard: i64,
) -> Replica<SimFs, FakeReplicationRpc> {
    let log_config = log_config_with(dir, SEGMENT_SIZE);
    open_replica(runtime, SimFs::new(), log_config, Rc::default(), shard).await
}

/// The files of a replica stay open from one role to the next. The next task goes on after the last
/// entry applied, and between the two nothing applies what is committed.
#[test]
fn test_replica_goes_on_with_its_files_once_started_again() {
    run("restarted", async |runtime: Runtime, dir: PathBuf| {
        let replica = open_in(runtime, &dir, 0).await;
        let entries = (0..4).map(|o| write_entry(o, puts(vec![put("k", o.to_string())])));
        append_all(replica.log().wal(), entries).await;
        let offsets = replica.log().offsets().clone();
        let mut replica = started(replica);
        offsets.set_commit(1);
        applied_up_to(&replica, 1).await;
        replica.stop().await;

        offsets.set_commit(3);
        oxia_rt::sleep(Duration::from_millis(50)).await;
        assert_eq!(replica.reader().applied_offset(), 1);

        let mut replica = started(replica);
        applied_up_to(&replica, 3).await;
        replica.stop().await;
        // It is the same log, as the roles left it
        assert_eq!(replica.log().last_offset(), 3);
        assert_eq!(offsets.applied_offset(), 3);
        replica.close().await.unwrap();
    });
}

/// The task has handles of its own, which go with it as it ends: a replica that is stopped has the
/// only handle on its database, and one that closes stops its task first.
#[test]
fn test_replica_stop_drops_the_handles_of_its_task() {
    run("handles", async |runtime: Runtime, dir: PathBuf| {
        let mut replica = open_in(runtime, &dir, 0).await;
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
        let closed = oxia_rt::timeout(Duration::from_secs(10), replica.close()).await;
        closed.expect("the task holds the database").unwrap();
    });
}

/// One task at a time has the database: one that starts while another runs goes on once that one
/// ended, after the entry that it applied last.
#[test]
fn test_replica_start_ends_the_task_before() {
    run("started-twice", async |runtime: Runtime, dir: PathBuf| {
        let replica = open_in(runtime, &dir, 0).await;
        let entries = (0..4).map(|o| write_entry(o, puts(vec![put("k", o.to_string())])));
        append_all(replica.log().wal(), entries).await;
        let offsets = replica.log().offsets().clone();
        let first = started(replica);
        offsets.set_commit(1);
        applied_up_to(&first, 1).await;

        let mut second = started(first);
        offsets.set_commit(3);
        applied_up_to(&second, 3).await;

        // A change of the replica itself waits for the task too
        second.set_term(2, None).await.unwrap();
        assert_eq!(second.reader().term().number, 2);
        let handles = format!("{:?}", second.reader());
        assert_eq!(handles, "DbReader { handles: 1, .. }");
        second.close().await.unwrap();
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
