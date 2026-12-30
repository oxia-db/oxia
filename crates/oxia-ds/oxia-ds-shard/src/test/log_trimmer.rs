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

//! The tests of the trimmer, from Go's `trimmer_test.go`: its passes, each at the time that the test gives, and
//! the task that makes them. The entries are a millisecond apart, from `at(0)`, and stay for two.

use std::cell::Cell;
use std::io;
use std::path::Path;
use std::rc::Rc;

use buffa::Message;
use oxia_ds_db::INVALID_OFFSET;
use oxia_ds_db::tests::CapturedLogs;
use oxia_proto::replication::LogEntry;

use super::*;
use crate::log::tests::{NAMESPACE, append_all, entry, eventually, open_trimmed_to, run};

/// The entries of each log. Seven fill a segment: the last one, which is being written, starts at 35.
const ENTRIES: i64 = 40;

/// The time `millis` after that of the first entry.
fn at(millis: u64) -> u64 {
    1_767_225_600_000 + millis
}

/// What the flush of the database does, which each trim waits for.
#[derive(Clone, Default)]
struct Flush {
    count: Rc<Cell<u32>>,
    fails: Rc<Cell<bool>>,
}

/// The trimmer of an empty log in `dir`, whose passes only the test makes.
async fn open(dir: &Path, flush: &Flush) -> LogTrimmer {
    let expired = WatchedOffset::at(INVALID_OFFSET);
    let Flush { count, fails } = flush.clone();
    let before_trim = async move || {
        count.set(count.get() + 1);
        if fails.get() {
            return Err(io::Error::other("failed to flush"));
        }
        Ok(())
    };
    LogTrimmer {
        namespace: NAMESPACE.to_owned(),
        shard: 0,
        wal: open_trimmed_to(dir, &expired, before_trim).await,
        applied: WatchedOffset::at(INVALID_OFFSET),
        expired,
        retention: Duration::from_millis(2),
    }
}

/// As [`open`], of a log that holds [`ENTRIES`], none of them applied.
async fn open_filled(dir: &Path, flush: &Flush) -> LogTrimmer {
    let trimmer = open(dir, flush).await;
    let entries = (0..ENTRIES).map(|offset| LogEntry {
        timestamp: at(offset as u64),
        ..entry(1, offset, 8 * 1024)
    });
    append_all(&trimmer.wal, entries).await;
    trimmer
}

/// A pass finds the last entry past the retention, and the segments up to it go: not the one that holds the next
/// entry, nor the last one, which is being written.
#[compio::test]
async fn test_wal_trimmer() {
    run("trimmer", async |dir| {
        let trimmer = open_filled(&dir, &Flush::default()).await;
        trimmer.applied.set(ENTRIES - 1);
        for (now, expired, first) in [
            (1, INVALID_OFFSET, 0),
            (2, 0, 0),
            (7, 5, 0),
            (8, 6, 7),
            (9, 7, 7),
            (37, 35, 35),
            (1000, 39, 35),
        ] {
            trimmer.trim(at(now)).await.unwrap();
            assert_eq!(trimmer.expired.get(), expired, "at {now}");
            eventually(|| trimmer.wal.first_offset() == first).await;
        }
        assert_eq!(trimmer.wal.head(), ENTRIES as u64);
        trimmer.wal.close().await.unwrap();
    })
    .await;
}

/// However old they are, the entries that the database hasn't applied stay: those that aren't committed, and
/// those that a crash would have it apply again.
#[compio::test]
async fn test_wal_trim_up_to_the_applied_offset() {
    run("applied", async |dir| {
        let trimmer = open_filled(&dir, &Flush::default()).await;
        for (applied, first) in [(INVALID_OFFSET, 0), (5, 0), (6, 7), (33, 28), (34, 35)] {
            trimmer.applied.set(applied);
            trimmer.trim(at(1000)).await.unwrap();
            assert_eq!(trimmer.expired.get(), applied);
            eventually(|| trimmer.wal.first_offset() == first).await;
        }
        trimmer.wal.close().await.unwrap();
    })
    .await;
}

/// The database is flushed before a segment goes, and only then. None goes if it fails: the log tries again
/// once the next entry is past the retention, where Go's does at its next pass.
#[compio::test]
async fn test_wal_trimmer_flushes_database_before_deleting_segments() {
    run("flush", async |dir| {
        let flush = Flush::default();
        let trimmer = open_filled(&dir, &flush).await;
        trimmer.applied.set(ENTRIES - 1);
        // Not all of the first segment
        trimmer.trim(at(7)).await.unwrap();
        flush.fails.set(true);
        trimmer.trim(at(8)).await.unwrap();
        eventually(|| flush.count.get() > 0).await;
        flush.fails.set(false);
        trimmer.trim(at(9)).await.unwrap();
        eventually(|| trimmer.wal.first_offset() == 7).await;
        assert_eq!(flush.count.get(), 2);
        trimmer.wal.close().await.unwrap();
    })
    .await;
}

/// There is nothing to look for in a log without an entry, also in one that starts over after a snapshot.
#[compio::test]
async fn test_trimmer_do_trim_skips_empty_wal() {
    run("empty", async |dir| {
        let trimmer = open(&dir, &Flush::default()).await;
        trimmer.trim(at(1000)).await.unwrap();
        assert_eq!(trimmer.expired.get(), INVALID_OFFSET);
        trimmer.wal.reset(42, 0).await.unwrap();
        trimmer.applied.set(41);
        trimmer.trim(at(1000)).await.unwrap();
        assert_eq!((trimmer.wal.first_offset(), trimmer.wal.head()), (42, 42));
        trimmer.wal.close().await.unwrap();
    })
    .await;
}

/// A pass that can't read an entry that it looks at fails, and nothing goes.
#[compio::test]
async fn test_trimmer_do_trim_fails_when_binary_search_hits_unreadable_entry() {
    run("unreadable", async |dir| {
        let trimmer = open_filled(&dir, &Flush::default()).await;
        trimmer.wal.close().await.unwrap();
        // The first one that it looks at, in the middle: the last of the third segment
        let segment = dir.join("14.txnx");
        let mut bytes = std::fs::read(&segment).unwrap();
        let damaged = LogEntry {
            timestamp: at(20),
            ..entry(1, 20, 8 * 1024)
        };
        let record = 12 + damaged.encoded_len() as usize;
        bytes[7 * record - 1] ^= 0xff;
        std::fs::write(&segment, bytes).unwrap();

        let trimmer = open(&dir, &Flush::default()).await;
        trimmer.applied.set(ENTRIES - 1);
        let error = trimmer.trim(at(1000)).await.unwrap_err();
        assert!(
            matches!(error, ShardError::LogFailed(fanwal::Error::Corrupt { .. })),
            "{error}"
        );
        assert_eq!(trimmer.expired.get(), INVALID_OFFSET);
        trimmer.wal.close().await.unwrap();
    })
    .await;
}

/// The task goes on after a pass that fails, which it logs, until its context ends.
#[compio::test]
async fn test_trimmer_run_goes_on_after_a_failure() {
    let logs = CapturedLogs::new(tracing::Level::ERROR);
    let failed = "Failed to trim the wal";
    run("failures", async |dir| {
        let trimmer = open(&dir, &Flush::default()).await;
        let wal = trimmer.wal.clone();
        wal.append(0, &[0xff]).await.unwrap();
        trimmer.applied.set(0);
        let ctx = CancellationToken::new();
        let running = oxia_rt::spawn(trimmer.run(ctx.clone()));
        eventually(|| logs.lines(failed).len() >= 2).await;
        ctx.cancel();
        running.await.unwrap();
        wal.close().await.unwrap();
    })
    .await;
}

/// The end of the context cuts a pass that waits, here for an entry that the log doesn't have yet: whoever closes
/// the log doesn't wait for a slow disk.
#[compio::test]
async fn test_trimmer_run_ends_in_the_middle_of_a_pass() {
    run("cut", async |dir| {
        let trimmer = open(&dir, &Flush::default()).await;
        let (wal, expired) = (trimmer.wal.clone(), trimmer.expired.clone());
        trimmer.applied.set(0);
        let ctx = CancellationToken::new();
        let running = oxia_rt::spawn(trimmer.run(ctx.clone()));
        oxia_rt::sleep(MIN_TRIMMING_INTERVAL * 2).await;
        ctx.cancel();
        let ended = oxia_rt::timeout(Duration::from_secs(10), running).await;
        ended.expect("it doesn't wait for the entry").unwrap();
        assert_eq!(expired.get(), INVALID_OFFSET);
        wal.close().await.unwrap();
    })
    .await;
}

#[test]
fn test_trimming_interval() {
    let seconds = Duration::from_secs;
    for (retention, interval) in [
        (Duration::ZERO, Duration::from_millis(500)),
        (seconds(60), seconds(60)),
        (seconds(60 * 60), seconds(10 * 60)),
    ] {
        assert_eq!(trimming_interval(retention), interval, "{retention:?}");
    }
}
