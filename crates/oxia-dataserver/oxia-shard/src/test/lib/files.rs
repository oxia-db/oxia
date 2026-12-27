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

//! The files that the tests of a shard's parts run on, its log and its database, and how the two open and
//! close together. The tests of the states have what becomes of them.

use std::path::Path;
use std::rc::Rc;
use std::time::Duration;

use oxia_db::tests::{CLOSE_GRACE, put, puts, write_entry};
use oxia_db::{Database, DatabaseReader, Db, Factory, Term, TermConfig};
use oxia_key::compare::Encoder;
use roble::Fs;
use roble::sim::SimFs;

use crate::error::ShardError;
use crate::log::Log;
use crate::log::tests::{
    NAMESPACE, SEGMENT_SIZE, append_all, databases, log_buffer, log_config_with, run,
};
use crate::replication::tests::FakeReplicationProvider;
use crate::state::apply_committed::Applying;
use crate::state::{CommitOffset, OpenFiles, now_millis};
use crate::tests::new_shard;
use crate::{DirectorConfig, LogConfig, Shard};

/// What a state has of a shard.
pub(crate) type Files = (Shard<SimFs, FakeReplicationProvider>, OpenFiles<SimFs>);

/// Records `term` in `db`, as a new term does.
pub(crate) async fn record_term<F: Fs>(db: &mut Db<F>, term: i64) {
    let term = Term {
        number: term,
        config: TermConfig::of_new_term(None),
    };
    db.set_term(&term, now_millis()).await.unwrap();
}

/// Those of `shard` in term 1, which no state has yet: a log in `log_config`, and a new database
/// on `fs`. The member calls the others through `replication_provider`.
pub(crate) async fn open_files(
    fs: SimFs,
    log_config: LogConfig,
    replication_provider: Rc<FakeReplicationProvider>,
    id: i64,
) -> Files {
    let databases = databases(fs, "data");
    open_on(databases, log_config, replication_provider, id).await
}

/// As [`open_files`], with a database of `databases`.
pub(crate) async fn open_on(
    databases: Rc<Factory<SimFs>>,
    log_config: LogConfig,
    replication_provider: Rc<FakeReplicationProvider>,
    id: i64,
) -> Files {
    let config = DirectorConfig {
        databases,
        log_config,
        log_buffer: log_buffer(),
        replication_provider,
        checksum_interval: None,
    };
    let shard = new_shard(id, NAMESPACE, config);
    let key_sorting = Some(Encoder::Hierarchical);
    let opened = shard.open_files(key_sorting).await;
    let (log, mut db, commit) = opened.unwrap();
    record_term(&mut db, 1).await;
    (shard, (log, db, commit))
}

/// Those of `shard` in term 1, with the log in `dir`.
pub(crate) async fn open_in(dir: &Path, shard: i64) -> Files {
    let log_config = log_config_with(dir, SEGMENT_SIZE);
    open_files(SimFs::new(), log_config, Rc::default(), shard).await
}

/// Closes the log, then the database, as a shard does.
pub(crate) async fn close_files<F: Fs + 'static>(log: Log, db: Db<F>) -> Result<(), ShardError> {
    let log = log.close().await;
    db.close().await?;
    log
}

/// Has the log hold forty entries of 8 KiB, more than a segment, which are committed.
async fn commit_segments(log: &Log, commit: &mut CommitOffset) {
    let entries = (0..40).map(|n| write_entry(n, puts(vec![put("k", "v".repeat(8 * 1024))])));
    append_all(log.wal(), entries).await;
    commit.commit(39);
}

/// Waits until the log has trimmed a segment, a second at most: whether it has.
async fn is_trimmed(log: &Log) -> bool {
    let trimmed = async {
        while log.reader().start_offset() == 0 {
            oxia_rt::sleep(Duration::from_millis(10)).await;
        }
    };
    let trimmed = oxia_rt::timeout(Duration::from_secs(1), trimmed).await;
    trimmed.is_ok()
}

/// The log removes the segments that the database applied, once the database is flushed, which has
/// their entries after a crash, and none while the flush fails.
#[compio::test]
async fn test_files_flush_the_database_before_the_log_trims() {
    for fails in [false, true] {
        run("flushes", async |dir| {
            let fs = SimFs::new();
            let config = log_config_with(&dir, SEGMENT_SIZE);
            let (shard, (log, mut db, mut commit)) =
                open_files(fs.clone(), config, Rc::default(), 0).await;
            commit_segments(&log, &mut commit).await;
            if fails {
                fs.fail_at(1);
            }
            let mut applying = Applying::new(&shard, 1, log.reader(), commit.committed());
            applying.apply_up_to(&mut db, 39).await.unwrap();
            assert_eq!(is_trimmed(&log).await, !fails);
            if !fails {
                fs.crash();
                drop((applying, db));
                let databases = databases(fs, "data");
                let db = databases.open(NAMESPACE, 0, None).await.unwrap();
                assert_eq!(db.reader().applied_offset(), 39);
            }
            log.close().await.unwrap();
        })
        .await;
    }
}

/// The log doesn't keep the database open, and still trims once that has closed, with nothing left to
/// flush.
#[compio::test]
async fn test_files_close_the_database_while_the_log_is_open() {
    run("closes", async |dir| {
        let (shard, (log, mut db, mut commit)) = open_in(&dir, 0).await;
        commit_segments(&log, &mut commit).await;
        let weak = db.reader().downgrade();
        let mut applying = Applying::new(&shard, 1, log.reader(), commit.committed());
        // The segments are trimmed only as this ends, or once the database has closed
        applying.apply_up_to(&mut db, 39).await.unwrap();
        drop(applying);
        let closed = async { db.close().await };
        let closed = oxia_rt::timeout(CLOSE_GRACE / 2, closed).await;
        closed.expect("nothing holds the database open").unwrap();
        assert!(weak.upgrade().is_none());
        assert!(is_trimmed(&log).await);
        log.close().await.unwrap();
    })
    .await;
}

/// A log that can't open leaves the database closed: it opens again.
#[compio::test]
async fn test_files_close_the_database_when_the_log_cant_open() {
    run("fails", async |dir| {
        let shards = dir.join(NAMESPACE);
        std::fs::create_dir_all(&shards).unwrap();
        // A file where the directory of the shard's log goes
        std::fs::write(shards.join("shard-0"), b"").unwrap();
        let config = DirectorConfig {
            databases: databases(SimFs::new(), "data"),
            log_config: log_config_with(&dir, SEGMENT_SIZE),
            log_buffer: log_buffer(),
            replication_provider: Rc::<FakeReplicationProvider>::default(),
            checksum_interval: None,
        };
        let shard = new_shard(0, NAMESPACE, config);
        let err = shard.open_files(None).await.map(drop).unwrap_err();
        assert!(matches!(err, ShardError::LogFailed(_)), "{err}");
        let db = shard.inner.config.databases.open(NAMESPACE, 0, None).await;
        db.unwrap().close().await.unwrap();
    })
    .await;
}
