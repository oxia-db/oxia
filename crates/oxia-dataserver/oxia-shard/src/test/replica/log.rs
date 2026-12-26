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

//! The tests of the log of a shard, on the format of the Go WAL, and the
//! fixtures of the logs of the other tests.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use buffa::Message;
use fanwal::{Buffer, Permits};
use oxia_db::tests::{follow, put, puts, write_entry};
use oxia_db::{Database, Db, Factory, FactoryConfig, INVALID_OFFSET};
use oxia_proto::io::oxia::proto::v1::{PutRequest, WriteRequest};
use oxia_proto::proto::__buffa::oneof::log_entry_value;
use oxia_proto::proto::{LogEntryValue, WriteRequests};
use oxia_proto::replication::LogEntry;
use oxia_rt::Runtime;
use roble::sim::SimFs;

use super::*;
use crate::DEFAULT_SEGMENT_SIZE;

/// The size of the segments of the logs of the tests: the smallest.
pub const SEGMENT_SIZE: u64 = 64 * 1024;

/// The namespace of the logs of the tests.
pub const NAMESPACE: &str = "default";

/// The logs that the Go tests wrote, as `TestWalGolden`, in the Go tree.
pub const GO_LOGS_DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../oxiad/dataserver/wal/testdata/default"
);

/// A directory of its own for a test, removed once dropped: in memory when
/// the machine has a tmpfs, where a sync costs nothing, as on the simulated
/// filesystem of the other stores.
#[derive(Debug)]
pub struct TempDir(pub PathBuf);

impl TempDir {
    pub fn new(name: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let shm = Path::new("/dev/shm");
        let base = if shm.is_dir() {
            shm.to_path_buf()
        } else {
            std::env::temp_dir()
        };
        let dir = base.join(format!("oxia-shard-{name}-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// The logs in `dir`, with segments of the default size.
pub fn log_config(dir: &Path) -> LogConfig {
    log_config_with(dir, DEFAULT_SEGMENT_SIZE)
}

/// The logs in `dir`, with segments of `segment_size`.
pub fn log_config_with(dir: &Path, segment_size: u64) -> LogConfig {
    LogConfig {
        base_dir: dir.to_path_buf(),
        segment_size,
    }
}

/// The databases in `data_dir` of `fs`, with a cache of their own, which is empty.
pub fn databases<F: Fs>(fs: F, runtime: Runtime, data_dir: impl Into<PathBuf>) -> Rc<Factory<F>> {
    let config = FactoryConfig {
        data_dir: data_dir.into(),
        cache_size_mb: 1,
        ..FactoryConfig::default()
    };
    Rc::new(Factory::new(fs, runtime, config))
}

/// The database of the shard 0 in `fs`, which the hooks of a log flush.
pub async fn open_db(runtime: &Runtime, fs: &SimFs) -> Db<SimFs> {
    let databases = databases(fs.clone(), runtime.clone(), "data");
    databases.open(NAMESPACE, 0, None).await.unwrap()
}

/// A handle on a database that is closed: there is nothing to flush.
async fn closed_db() -> WeakDbReader<SimFs> {
    let db = open_db(&Runtime::compio(), &SimFs::new()).await;
    let closed = db.reader().downgrade();
    db.close().await.unwrap();
    closed
}

/// A cache of the entries of the logs of a test.
pub fn log_buffer() -> Buffer {
    Buffer::new(&Permits::new(16 << 20)).unwrap()
}

/// As `goldenEntry` in the Go test: the entry at `offset` of a Go log, a
/// write with one put. The term changes at offset 10.
pub fn go_log_entry(offset: i64) -> LogEntry {
    let put = PutRequest {
        key: format!("/key-{offset:03}").into_bytes(),
        value: format!("value-{offset:03}").into_bytes(),
        ..Default::default()
    };
    let value = LogEntryValue {
        value: Some(log_entry_value::Value::Requests(WriteRequests {
            writes: vec![WriteRequest {
                puts: vec![put],
                ..Default::default()
            }],
            ..Default::default()
        })),
        ..Default::default()
    };
    LogEntry {
        term: if offset < 10 { 1 } else { 2 },
        offset,
        value: value.encode_to_vec(),
        timestamp: 1_767_225_600_000 + offset as u64,
        ..Default::default()
    }
}

/// An entry of `term` at `offset`, of `size` bytes of value.
pub fn entry(term: i64, offset: i64, size: usize) -> LogEntry {
    LogEntry {
        term,
        offset,
        value: vec![b'v'; size],
        timestamp: 1,
        ..Default::default()
    }
}

pub fn entry_id(term: i64, offset: i64) -> EntryId {
    EntryId {
        term,
        offset,
        ..EntryId::default()
    }
}

/// Runs `test` on a runtime of compio, with a directory of its own.
pub fn run<F: Future<Output = ()>>(name: &str, test: impl FnOnce(Runtime, PathBuf) -> F) {
    let dir = TempDir::new(name);
    Runtime::block_on_compio(|runtime| test(runtime, dir.0.clone())).unwrap();
}

impl ShardLog {
    /// fanwal's own handle, for a test that does with the log what no part of the shard does.
    pub(crate) fn wal(&self) -> &Log {
        &self.log
    }
}

/// The log of `shard` of `namespace` in `config`, whose database applied the entries up to
/// `applied_offset`.
pub(crate) async fn open_log(
    config: &LogConfig,
    namespace: &str,
    shard: i64,
    applied_offset: i64,
) -> Result<ShardLog, ShardError> {
    let hooks = ShardHooks::new(namespace, shard, closed_db().await);
    ShardLog::open(config, &log_buffer(), hooks, applied_offset).await
}

/// Opens the log of `shard` in `dir`, whose database applied the entries up
/// to `applied_offset`.
pub async fn open(dir: &Path, shard: i64, applied_offset: i64) -> Result<Log, ShardError> {
    let config = log_config_with(dir, SEGMENT_SIZE);
    Ok(open_log(&config, NAMESPACE, shard, applied_offset)
        .await?
        .log)
}

/// Appends `entry` to `wal`, at its own offset.
pub fn append(wal: &Log, entry: &LogEntry) -> fanwal::Append {
    wal.append(entry.offset as u64, &entry.encode_to_vec())
}

/// Appends `entries` to `wal`, and waits for them to be durable.
pub async fn append_all(wal: &Log, entries: impl IntoIterator<Item = LogEntry>) {
    for entry in entries {
        append(wal, &entry).await.unwrap();
    }
}

/// The entry at `offset` of `wal`, which holds it.
pub async fn entry_at(wal: &Log, offset: i64) -> fanwal::Entry {
    let mut cursor = wal.cursor(offset as u64).unwrap();
    cursor.next().await.unwrap().unwrap()
}

/// The directory of the log of `shard` in `dir`.
pub fn shard_dir(dir: &Path, shard: i64) -> PathBuf {
    dir.join(NAMESPACE).join(format!("shard-{shard}"))
}

/// Copies the log of `shard` that the Go WAL wrote, as `TestWalGolden`, into
/// `target`.
pub fn copy_go_wal(shard: i64, target: &Path) {
    let go = Path::new(GO_LOGS_DIR).join(format!("shard-{shard}"));
    fs::create_dir_all(target).unwrap();
    for file in fs::read_dir(&go).unwrap() {
        let file = file.unwrap();
        fs::copy(file.path(), target.join(file.file_name())).unwrap();
    }
}

/// Checks that the log in `dir` holds segments of the Go WAL's format only
/// (V1, `.txnx`, or the older `.txn`), and none of fanwal's own (V2,
/// `.seg`), and returns their names.
pub fn assert_v1(dir: &Path) -> Vec<String> {
    let names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|file| file.unwrap().file_name().into_string().unwrap())
        .collect();
    assert!(
        names.iter().any(|name| name.ends_with(".txnx")),
        "{names:?}"
    );
    assert!(
        !names.iter().any(|name| name.ends_with(".seg")),
        "{names:?}"
    );
    names
}

/// The size of the record of an entry in a segment of the Go WAL.
fn record_size(entry: &LogEntry) -> usize {
    12 + entry.encoded_len() as usize
}

/// A log writes the bytes that the Go WAL writes: the records of the Go
/// segments, chained across them, are the first bytes of the log's segment.
#[test]
fn test_shard_log_writes_the_go_wal_bytes() {
    run("golden", async |_, dir| {
        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        append_all(&wal, (0..20).map(go_log_entry)).await;
        wal.close().await.unwrap();
        // A new log is in the Go WAL's format
        assert_v1(&shard_dir(&dir, 0));

        let written = fs::read(shard_dir(&dir, 0).join("0.txnx")).unwrap();
        let mut go = Vec::new();
        for (base, end) in [(0, 9), (9, 18), (18, 20)] {
            let segment = fs::read(Path::new(GO_LOGS_DIR).join(format!("shard-0/{base}.txnx")));
            let used: usize = (base..end).map(|o| record_size(&go_log_entry(o))).sum();
            go.extend_from_slice(&segment.unwrap()[..used]);
        }
        assert_eq!(&written[..go.len()], &go[..]);
    });
}

/// A log reads the logs that the Go WAL wrote, the one with a segment of the
/// format before V1 included, with their CRCs.
#[test]
fn test_shard_log_reads_the_go_wal() {
    run("go-logs", async |_, dir| {
        for (shard, entries) in [(0, 20), (1, 12)] {
            copy_go_wal(shard, &shard_dir(&dir, shard));
            // Without a commit offset: the log would trim what it applied
            let wal = open(&dir, shard, INVALID_OFFSET).await.unwrap();
            assert_eq!(wal.first_offset(), 0, "shard {shard}");
            assert_eq!(wal.head(), entries as u64, "shard {shard}");
            for offset in 0..entries {
                let read = entry_at(&wal, offset).await;
                let decoded = LogEntry::decode_from_slice(&read).unwrap();
                assert_eq!(decoded, go_log_entry(offset), "shard {shard}");
            }
            wal.close().await.unwrap();
        }
    });
}

/// A log that the Go WAL wrote takes appends in its format: each new record is
/// a V1 record, chained after the CRC of the last entry that Go wrote, and the
/// whole log reads back, Go's entries and the new ones.
#[test]
fn test_shard_log_appends_to_a_go_wal_in_its_format() {
    run("go-append", async |_, dir| {
        let target = shard_dir(&dir, 0);
        copy_go_wal(0, &target);
        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        let last_go_crc = entry_at(&wal, 19).await.meta().checksum.unwrap();
        let mut previous = last_go_crc;
        let mut records = Vec::new();
        for offset in 20..25 {
            let entry = go_log_entry(offset);
            let meta = append(&wal, &entry).await.unwrap();
            assert_eq!(meta.offset, offset as u64);
            assert_eq!(meta.previous_checksum, Some(previous));
            previous = meta.checksum.unwrap();
            let payload = entry.encode_to_vec();
            let mut record = Vec::new();
            record.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            record.extend_from_slice(&meta.previous_checksum.unwrap().to_be_bytes());
            record.extend_from_slice(&previous.to_be_bytes());
            record.extend_from_slice(&payload);
            records.push(record);
        }
        wal.close().await.unwrap();

        let names = assert_v1(&target);
        let mut segments = Vec::new();
        for name in names.iter().filter(|name| name.ends_with(".txnx")) {
            segments.push(fs::read(target.join(name)).unwrap());
        }
        for record in &records {
            let found = segments
                .iter()
                .any(|segment| segment.windows(record.len()).any(|bytes| bytes == record));
            assert!(found, "a V1 record of {} bytes", record.len());
        }

        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        for offset in 0..25 {
            let read = entry_at(&wal, offset).await;
            assert_eq!(
                LogEntry::decode_from_slice(&read).unwrap(),
                go_log_entry(offset)
            );
        }
        wal.close().await.unwrap();
    });
}

/// The CRCs that a log gives its entries are those of the Go WAL: an entry
/// read back has the CRC that its append resolved to, chained after the one
/// before.
#[test]
fn test_shard_log_chains_the_crcs() {
    run("crcs", async |_, dir| {
        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        let mut previous = 0;
        for offset in 0..5 {
            let meta = append(&wal, &go_log_entry(offset)).await.unwrap();
            assert_eq!(meta.previous_checksum, Some(previous));
            previous = meta.checksum.unwrap();
            assert_eq!(entry_at(&wal, offset).await.meta(), meta);
        }
        wal.close().await.unwrap();
    });
}

/// A truncation never drops an entry that a quorum committed.
#[test]
fn test_shard_log_truncate_keeps_the_committed_entries() {
    run("truncate", async |_, dir| {
        let config = log_config_with(&dir, SEGMENT_SIZE);
        let opened = open_log(&config, NAMESPACE, 0, INVALID_OFFSET).await;
        let log = opened.unwrap();
        append_all(log.wal(), (0..10).map(|o| entry(1, o, 10))).await;
        log.offsets().set_commit(5);
        let below = log.truncate(3).await.unwrap_err();
        assert!(matches!(below, fanwal::Error::BelowCommit { commit: 5 }));
        assert_eq!(log.last_offset(), 9);
        log.truncate(6).await.unwrap();
        assert_eq!(log.last_offset(), 6);
        let past = log.truncate(9).await.unwrap_err();
        assert!(matches!(past, fanwal::Error::OutOfRange { .. }));
        log.close().await.unwrap();
    });
}

/// The log removes the segments that the database applied, once it flushed
/// the database, which has their entries after a crash, and none while the flush fails.
#[test]
fn test_shard_log_trims_the_applied_segments_after_a_flush() {
    for fails in [false, true] {
        run("trim", async |runtime, dir| {
            let config = log_config_with(&dir, SEGMENT_SIZE);
            let fs = SimFs::new();
            let mut db = open_db(&runtime, &fs).await;
            let hooks = ShardHooks::new(NAMESPACE, 0, db.reader().downgrade());
            let opened = ShardLog::open(&config, &log_buffer(), hooks, INVALID_OFFSET).await;
            let log = opened.unwrap();
            for offset in 0..40 {
                let entry = write_entry(offset, puts(vec![put("k", "v".repeat(8 * 1024))]));
                append_all(log.wal(), [entry.clone()]).await;
                follow(&mut db, &entry).await.unwrap();
            }
            assert_eq!(log.start_offset(), 0);
            if fails {
                fs.fail_at(1);
            }
            log.offsets().set_applied(39);
            for _ in 0..100 {
                if log.start_offset() > 0 {
                    break;
                }
                oxia_rt::sleep(Duration::from_millis(10)).await;
            }
            if fails {
                assert_eq!(log.start_offset(), 0);
            } else {
                assert!(log.start_offset() > 0, "{:?}", log.wal());
                fs.crash();
                drop(db);
                let db = open_db(&runtime, &fs).await;
                assert_eq!(db.reader().applied_offset(), 39);
            }
            log.close().await.unwrap();
        });
    }
}

/// A log that ends before the entries that the database holds, as after a
/// snapshot, starts over after them.
#[test]
fn test_wal_open_starts_over_a_log_behind_the_database() {
    run("behind", async |_, dir| {
        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        append_all(&wal, (0..5).map(|o| entry(1, o, 10))).await;
        wal.close().await.unwrap();
        let wal = open(&dir, 0, 20).await.unwrap();
        assert_eq!((wal.first_offset(), wal.head()), (21, 21));
        append_all(&wal, [entry(2, 21, 10)]).await;
        assert_eq!((wal.first_offset(), wal.head()), (21, 22));
        wal.close().await.unwrap();
    });
}

/// A log that starts over chains its first entry after the CRC that it gets with its
/// offset, as after a snapshot, and never starts at a committed entry.
#[test]
fn test_shard_log_starts_over_at_an_offset_after_a_crc() {
    run("start-at", async |_, dir| {
        let wal = open(&dir, 0, 2).await.unwrap();
        append_all(&wal, (3..5).map(|o| entry(1, o, 10))).await;
        let committed = wal.reset(2, 0).await.unwrap_err();
        assert!(
            matches!(committed, fanwal::Error::BelowCommit { commit: 2 }),
            "{committed}"
        );
        wal.reset(10, 0xdead_beef).await.unwrap();
        assert_eq!((wal.first_offset(), wal.head()), (10, 10));
        assert_eq!(wal.next_offset(), 10);
        let meta = append(&wal, &entry(1, 10, 10)).await.unwrap();
        assert_eq!(meta.offset, 10);
        assert_eq!(meta.previous_checksum, Some(0xdead_beef));
        wal.close().await.unwrap();
    });
}

/// Of a tail that a crash cut short, a log discards what is past the commit
/// offset, and fails on damage up to it.
#[test]
fn test_wal_open_discards_a_damaged_tail_past_the_commit_offset() {
    run("damaged", async |_, dir| {
        let entries: Vec<_> = (0..10).map(go_log_entry).collect();
        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        append_all(&wal, entries.clone()).await;
        wal.close().await.unwrap();
        let end: usize = entries.iter().map(record_size).sum();
        let segment = shard_dir(&dir, 0).join("0.txnx");
        let mut bytes = fs::read(&segment).unwrap();
        bytes[end - 1] ^= 0xff;
        fs::write(&segment, &bytes).unwrap();

        let corrupt = open(&dir, 0, 9).await.unwrap_err();
        assert!(
            matches!(corrupt, ShardError::Log(fanwal::Error::Corrupt { .. })),
            "{corrupt}"
        );

        let wal = open(&dir, 0, 5).await.unwrap();
        assert_eq!(wal.head(), 9);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_shard_dir_rejects_an_invalid_namespace() {
    let dir = TempDir::new("namespace");
    let config = log_config(&dir.0);
    let error = super::shard_dir(&config, "../escape", 0).unwrap_err();
    assert!(matches!(error, ShardError::InvalidNamespace(_)), "{error}");
    assert_eq!(
        super::shard_dir(&config, NAMESPACE, 3).unwrap(),
        dir.0.join("default/shard-3")
    );
}

/// The hooks only log what happens to the log: fanwal recovers from a failed
/// write by itself, and a log that stopped for good fails every call.
#[test]
fn test_shard_hooks_log_what_happens_to_the_log() {
    use fanwal::Hooks;

    let logs = oxia_db::tests::CapturedLogs::new(tracing::Level::INFO);
    run("hooks", async |runtime, _| {
        let fs = SimFs::new();
        let mut db = open_db(&runtime, &fs).await;
        let entry = write_entry(0, puts(vec![put("k", "v")]));
        follow(&mut db, &entry).await.unwrap();
        fs.fail_at(1);
        let hooks = ShardHooks::new(NAMESPACE, 0, db.reader().downgrade());
        let flushed = hooks.before_trim(0).await.unwrap_err();
        assert!(flushed.to_string().contains("simulated failure"));
        hooks.on_disk_full().await;
        let cause = std::sync::Arc::new(io::Error::other("the disk failed"));
        hooks.on_write_error(std::sync::Arc::clone(&cause)).await;
        hooks.on_failed(cause).await;
    });
    for expected in [
        "Failed to flush the database before trimming the wal",
        "The disk has no room for the next segment of the wal",
        "A write of the wal failed: it fails the writes until the disk recovers",
        "The wal stopped for good: the shard fails its writes until the server restarts",
    ] {
        assert_eq!(logs.lines(expected).len(), 1, "{expected}");
    }
}

/// The hooks don't keep the database open. Once it closed, it has nothing left to flush: a trim
/// goes on.
#[test]
fn test_shard_hooks_flush_nothing_once_the_database_closed() {
    use fanwal::Hooks;

    run("closed", async |runtime, _| {
        let db = open_db(&runtime, &SimFs::new()).await;
        let hooks = ShardHooks::new(NAMESPACE, 0, db.reader().downgrade());
        db.close().await.unwrap();
        hooks.before_trim(0).await.unwrap();
    });
}

#[test]
fn test_shard_log_offsets_of_an_empty_log() {
    run("empty", async |_, dir| {
        let config = log_config_with(&dir, SEGMENT_SIZE);
        let opened = open_log(&config, NAMESPACE, 0, INVALID_OFFSET).await;
        let log = opened.unwrap();
        log.reset(42, 0).await.unwrap();
        assert_eq!((log.start_offset(), log.end_offset()), (42, 42));
        assert_eq!(log.first_offset(), INVALID_OFFSET);
        assert_eq!(log.last_offset(), INVALID_OFFSET);
        assert_eq!(log.next_offset(), 42);
        let last = log.last_entry_id().await.unwrap();
        assert_eq!(last, entry_id(INVALID_TERM, INVALID_OFFSET));
        log.close().await.unwrap();
    });
}

/// The offsets and the terms of the entries are those of the log, also of one that Go wrote.
#[test]
fn test_shard_log_offsets_of_a_go_wal() {
    run("go-offsets", async |_, dir| {
        for (shard, entries) in [(0, 20), (1, 12)] {
            copy_go_wal(shard, &shard_dir(&dir, shard));
            let config = log_config_with(&dir, SEGMENT_SIZE);
            let opened = open_log(&config, NAMESPACE, shard, INVALID_OFFSET).await;
            let log = opened.unwrap();
            assert_eq!(
                (log.start_offset(), log.end_offset()),
                (0, entries),
                "shard {shard}"
            );
            assert_eq!(log.first_offset(), 0, "shard {shard}");
            assert_eq!(log.last_offset(), entries - 1, "shard {shard}");
            assert_eq!(log.next_offset(), entries, "shard {shard}");
            assert_eq!(log.entry_id(9).await.unwrap(), entry_id(1, 9));
            let last = log.last_entry_id().await.unwrap();
            assert_eq!(last, entry_id(2, entries - 1));
            log.close().await.unwrap();
        }
    });
}

/// The log refuses an entry at another offset than its own: one before it failed,
/// or is missing. It takes no offset, and the next one is as it was.
#[test]
fn test_shard_log_append_refuses_another_offset_than_the_next() {
    run("out-of-order", async |_, dir| {
        let config = log_config_with(&dir, SEGMENT_SIZE);
        let opened = open_log(&config, NAMESPACE, 0, INVALID_OFFSET).await;
        let log = opened.unwrap();
        let mut buf = Vec::new();
        let error = log.append(&entry(1, 1, 10), &mut buf).await.unwrap_err();
        let expected = fanwal::Error::OutOfOrder {
            offset: 1,
            expected: 0,
        };
        assert_eq!(error.to_string(), expected.to_string());
        log.append(&entry(1, 0, 10), &mut buf).await.unwrap();
        assert_eq!(log.last_offset(), 0);
        log.close().await.unwrap();
    });
}

/// An entry that isn't a `LogEntry` has no term.
#[test]
fn test_shard_log_entry_id_fails_on_an_undecodable_entry() {
    run("undecodable", async |_, dir| {
        let config = log_config_with(&dir, SEGMENT_SIZE);
        let opened = open_log(&config, NAMESPACE, 0, INVALID_OFFSET).await;
        let log = opened.unwrap();
        log.wal().append(0, &[0xff]).await.unwrap();
        let error = log.last_entry_id().await.unwrap_err();
        assert!(
            matches!(error, ShardError::InvalidEntry { offset: 0, .. }),
            "{error}"
        );
        log.close().await.unwrap();
    });
}

/// The files of a log go with it, also those of one that can't delete itself any more.
#[test]
fn test_delete_log_removes_its_files() {
    use crate::replica::open_in;

    run("delete", async |runtime: Runtime, dir| {
        for (shard, closed) in [(0, false), (1, true)] {
            let replica = open_in(runtime.clone(), &dir, shard).await;
            let log = replica.log().clone();
            append_all(log.wal(), (0..3).map(|o| entry(1, o, 10))).await;
            if closed {
                log.clone().close().await.unwrap();
            }
            assert!(shard_dir(&dir, shard).exists());
            log.delete(replica.env()).await.unwrap();
            assert!(!shard_dir(&dir, shard).exists(), "closed: {closed}");
        }
    });
}
