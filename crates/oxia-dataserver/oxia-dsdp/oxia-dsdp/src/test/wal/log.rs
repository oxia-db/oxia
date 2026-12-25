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

use std::cell::Cell;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use buffa::Message;
use fanwal::{Buffer, Permits};
use oxia_db::INVALID_TERM;
use oxia_proto::io::oxia::proto::v1::{PutRequest, WriteRequest};
use oxia_proto::proto::__buffa::oneof::log_entry_value;
use oxia_proto::proto::{LogEntryValue, WriteRequests};
use oxia_proto::replication::{EntryId, LogEntry};
use oxia_rt::Runtime;

use super::*;
use crate::error::WalError;
use crate::wal::{
    FlushDatabase, LogStart, ShardHooks, ShardLog, WalOptions, appended_crc, max_entry_size,
    remove, set_applied, set_committed,
};
use fanwal::{CommitWatch, Log};

/// The size of the segments of the logs of the tests: the smallest.
pub const SEGMENT_SIZE: u64 = 64 * 1024;

/// The namespace of the logs of the tests.
pub const NAMESPACE: &str = "default";

/// The logs that the Go tests wrote, as `TestWalGolden`, in the Go tree.
pub const GO_LOGS_DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../../oxiad/dataserver/wal/testdata/default"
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
        let dir = base.join(format!("oxia-dsdp-{name}-{}-{n}", std::process::id()));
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
pub fn wal_options(dir: &Path) -> WalOptions {
    wal_options_with(dir, crate::wal::DEFAULT_SEGMENT_SIZE)
}

/// The logs in `dir`, with segments of `segment_size`.
pub fn wal_options_with(dir: &Path, segment_size: u64) -> WalOptions {
    WalOptions {
        base_dir: dir.to_path_buf(),
        segment_size,
    }
}

/// A flush of the database that succeeds, and how many times it ran.
pub fn count_flush() -> (FlushDatabase, Rc<Cell<u32>>) {
    let count = Rc::new(Cell::new(0));
    let counted = Rc::clone(&count);
    let flush: FlushDatabase = Rc::new(move || {
        counted.set(counted.get() + 1);
        Box::pin(async { Ok(()) })
    });
    (flush, count)
}

/// A flush of the database that fails.
pub fn fail_flush() -> FlushDatabase {
    Rc::new(|| Box::pin(async { Err(io::Error::other("the store failed")) }))
}

/// A cache of the entries of the logs of a test.
pub fn wal_buffer() -> Buffer {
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

/// Runs `test` on a runtime of compio, with a directory of its own.
pub fn run<F: Future<Output = ()>>(name: &str, test: impl FnOnce(Runtime, PathBuf) -> F) {
    let dir = TempDir::new(name);
    Runtime::block_on_compio(|runtime| test(runtime, dir.0.clone())).unwrap();
}

/// The log of `shard` of `namespace` in `options` that opens at `start`, with its applied and
/// quorum watches.
pub(crate) async fn open_watched(
    options: &WalOptions,
    namespace: &str,
    shard: i64,
    start: LogStart,
) -> Result<(Log, CommitWatch, CommitWatch), WalError> {
    let (applied, quorum) = (CommitWatch::default(), CommitWatch::default());
    let hooks = ShardHooks::new(namespace, shard, count_flush().0);
    let log = crate::wal::open(options, &wal_buffer(), hooks, start, &applied, &quorum).await?;
    Ok((log, applied, quorum))
}

/// Opens the log of `shard` in `dir`, whose database applied the entries up
/// to `commit_offset`.
pub async fn open(dir: &Path, shard: i64, commit_offset: i64) -> Result<Log, WalError> {
    let options = wal_options_with(dir, SEGMENT_SIZE);
    let start = LogStart::after(commit_offset);
    let (log, _, _) = open_watched(&options, NAMESPACE, shard, start).await?;
    Ok(log)
}

/// Appends `entries` to `wal`, and waits for them to be durable.
pub async fn append_all(wal: &Log, entries: impl IntoIterator<Item = LogEntry>) {
    let mut buf = Vec::new();
    for entry in entries {
        let offset = entry.offset;
        appended_crc(wal.append_entry(&entry, &mut buf).await, offset).unwrap();
    }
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

fn id(term: i64, offset: i64) -> EntryId {
    EntryId {
        term,
        offset,
        ..EntryId::default()
    }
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
            assert_eq!(wal.first_entry_offset(), 0, "shard {shard}");
            assert_eq!(wal.last_offset(), entries - 1, "shard {shard}");
            for offset in 0..entries {
                let read = wal.read(offset).await.unwrap();
                let decoded = LogEntry::decode_from_slice(&read).unwrap();
                assert_eq!(decoded, go_log_entry(offset), "shard {shard}");
            }
            assert_eq!(wal.last_entry_id().await.unwrap(), id(2, entries - 1));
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
        let last_go_crc = wal.read(19).await.unwrap().meta().checksum.unwrap();
        let mut buf = Vec::new();
        let mut previous = last_go_crc;
        let mut records = Vec::new();
        for offset in 20..25 {
            let entry = go_log_entry(offset);
            let meta = wal.append_entry(&entry, &mut buf).await.unwrap();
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
            let read = wal.read(offset).await.unwrap();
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
        let mut buf = Vec::new();
        let mut previous = 0;
        for offset in 0..5 {
            let meta = wal
                .append_entry(&go_log_entry(offset), &mut buf)
                .await
                .unwrap();
            assert_eq!(meta.previous_checksum, Some(previous));
            previous = meta.checksum.unwrap();
            assert_eq!(wal.read(offset).await.unwrap().meta(), meta);
        }
        wal.close().await.unwrap();
    });
}

#[test]
fn test_shard_log_offsets_of_an_empty_log() {
    run("empty", async |_, dir| {
        let wal = open(&dir, 0, 41).await.unwrap();
        assert!(wal.is_empty());
        assert_eq!(wal.first_entry_offset(), INVALID_OFFSET);
        assert_eq!(wal.last_offset(), INVALID_OFFSET);
        assert_eq!(wal.head_offset(), 42);
        let max_entry_size = max_entry_size(&wal_options_with(&dir, SEGMENT_SIZE));
        assert_eq!(max_entry_size, (SEGMENT_SIZE - 12) as usize);
        assert_eq!(
            wal.last_entry_id().await.unwrap(),
            id(INVALID_TERM, INVALID_OFFSET)
        );
        let highest = wal.highest_entry_of_term(1).await.unwrap();
        assert_eq!(highest, id(INVALID_TERM, INVALID_OFFSET));
        wal.close().await.unwrap();
    });
}

#[test]
fn test_shard_log_read_fails_outside_the_log() {
    run("read", async |_, dir| {
        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        append_all(&wal, (0..3).map(|o| entry(1, o, 10))).await;
        let past = wal.read(3).await.unwrap_err();
        assert!(matches!(
            past,
            WalError::Log(fanwal::Error::OutOfRange { head: 3 })
        ));
        let before = wal.read(-1).await.unwrap_err();
        assert!(matches!(
            before,
            WalError::Log(fanwal::Error::Trimmed { .. })
        ));
        wal.close().await.unwrap();
    });
}

/// The highest entry of a term is found by a binary search on the terms,
/// which never go down.
#[test]
fn test_shard_log_highest_entry_of_term() {
    run("terms", async |_, dir| {
        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        let terms = [1, 1, 1, 3, 3, 4, 7, 7, 7, 7];
        append_all(&wal, terms.iter().zip(0..).map(|(&t, o)| entry(t, o, 10))).await;
        for (term, expected) in [
            (0, id(INVALID_TERM, INVALID_OFFSET)),
            (1, id(1, 2)),
            (2, id(1, 2)),
            (3, id(3, 4)),
            (4, id(4, 5)),
            (6, id(4, 5)),
            (7, id(7, 9)),
            (8, id(7, 9)),
        ] {
            assert_eq!(
                wal.highest_entry_of_term(term).await.unwrap(),
                expected,
                "{term}"
            );
        }
        wal.close().await.unwrap();
    });
}

/// A truncation never drops an entry that a quorum committed.
#[test]
fn test_shard_log_truncate_after_keeps_the_committed_entries() {
    run("truncate", async |_, dir| {
        let options = wal_options_with(&dir, SEGMENT_SIZE);
        let start = LogStart::after(INVALID_OFFSET);
        let (wal, _, quorum) = open_watched(&options, NAMESPACE, 0, start).await.unwrap();
        append_all(&wal, (0..10).map(|o| entry(1, o, 10))).await;
        set_committed(&quorum, 5);
        let below = wal.truncate_after(3).await.unwrap_err();
        assert!(matches!(
            below,
            WalError::Log(fanwal::Error::BelowCommit { commit: 5 })
        ));
        assert_eq!(wal.last_offset(), 9);
        wal.truncate_after(6).await.unwrap();
        assert_eq!(wal.last_offset(), 6);
        let past = wal.truncate_after(9).await.unwrap_err();
        assert!(matches!(
            past,
            WalError::Log(fanwal::Error::OutOfRange { .. })
        ));
        wal.close().await.unwrap();
    });
}

/// The applied offset moves the committed one, never back.
#[test]
fn test_shard_log_set_applied_commits() {
    run("applied", async |_, dir| {
        let options = wal_options_with(&dir, SEGMENT_SIZE);
        let start = LogStart::after(INVALID_OFFSET);
        let (wal, applied, quorum) = open_watched(&options, NAMESPACE, 0, start).await.unwrap();
        assert_eq!(quorum.get(), None);
        append_all(&wal, (0..3).map(|o| entry(1, o, 10))).await;
        set_committed(&quorum, INVALID_OFFSET);
        set_applied(&applied, &quorum, INVALID_OFFSET);
        assert_eq!(quorum.get(), None);
        set_applied(&applied, &quorum, 1);
        assert_eq!((applied.get(), quorum.get()), (Some(1), Some(1)));
        set_committed(&quorum, 0);
        assert_eq!(quorum.get(), Some(1));
        wal.close().await.unwrap();
    });
}

/// The log removes the segments that the database applied, once it flushed
/// the database, and none while the flush fails.
#[test]
fn test_shard_log_trims_the_applied_segments_after_a_flush() {
    for fails in [false, true] {
        run("trim", async |runtime, dir| {
            let options = wal_options_with(&dir, SEGMENT_SIZE);
            let start = LogStart::after(INVALID_OFFSET);
            let (flush, flushes) = count_flush();
            let flush = if fails { fail_flush() } else { flush };
            let (applied, quorum) = (CommitWatch::default(), CommitWatch::default());
            let hooks = ShardHooks::new(NAMESPACE, 0, flush);
            let wal = crate::wal::open(&options, &wal_buffer(), hooks, start, &applied, &quorum)
                .await
                .unwrap();
            append_all(&wal, (0..40).map(|o| entry(1, o, 8 * 1024))).await;
            assert_eq!(wal.first_entry_offset(), 0);
            set_applied(&applied, &quorum, 39);
            for _ in 0..100 {
                if wal.first_entry_offset() > 0 {
                    break;
                }
                runtime.sleep(Duration::from_millis(10)).await;
            }
            if fails {
                assert_eq!(wal.first_entry_offset(), 0);
            } else {
                assert!(wal.first_entry_offset() > 0, "{wal:?}");
                assert!(flushes.get() > 0);
            }
            wal.close().await.unwrap();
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
        assert!(wal.is_empty());
        assert_eq!(wal.head_offset(), 21);
        append_all(&wal, [entry(2, 21, 10)]).await;
        assert_eq!(wal.first_entry_offset(), 21);
        wal.close().await.unwrap();
    });
}

/// A log created with the CRC of the entry before it chains its first entry
/// after it, as after a snapshot.
#[test]
fn test_wal_open_chains_a_new_log_after_previous_crc() {
    run("previous-crc", async |_, dir| {
        let options = wal_options(&dir);
        let start = LogStart {
            commit_offset: 9,
            next_offset: 10,
            previous_crc: Some(0xdead_beef),
        };
        let (wal, _, _) = open_watched(&options, NAMESPACE, 0, start).await.unwrap();
        let meta = wal
            .append_entry(&entry(1, 10, 10), &mut Vec::new())
            .await
            .unwrap();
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
            matches!(corrupt, WalError::Log(fanwal::Error::Corrupt { .. })),
            "{corrupt}"
        );

        let wal = open(&dir, 0, 5).await.unwrap();
        assert_eq!(wal.last_offset(), 8);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_shard_dir_rejects_an_invalid_namespace() {
    let dir = TempDir::new("namespace");
    let options = wal_options(&dir.0);
    let error = crate::wal::shard_dir(&options, "../escape", 0).unwrap_err();
    assert!(
        matches!(error, WalError::InvalidNamespace { .. }),
        "{error}"
    );
    assert_eq!(
        crate::wal::shard_dir(&options, NAMESPACE, 3).unwrap(),
        dir.0.join("default/shard-3")
    );
}

/// A log is removed with its handle, or without one.
#[test]
fn test_shard_log_delete_and_remove() {
    run("delete", async |_, dir| {
        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        append_all(&wal, (0..3).map(|o| entry(1, o, 10))).await;
        wal.delete().await.unwrap();
        assert!(!shard_dir(&dir, 0).exists());

        let wal = open(&dir, 1, INVALID_OFFSET).await.unwrap();
        wal.close().await.unwrap();
        remove(&wal_options(&dir), NAMESPACE, 1).await.unwrap();
        assert!(!shard_dir(&dir, 1).exists());
    });
}

/// The log refuses an entry at another offset than its own: one before it failed,
/// or is missing. It takes no offset, and the next one is as it was.
#[test]
fn test_append_entry_refuses_another_offset_than_the_next() {
    run("out-of-order", async |_, dir| {
        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        let appended = wal.append_entry(&entry(1, 1, 10), &mut Vec::new()).await;
        let error = appended_crc(appended, 1).unwrap_err();
        assert!(
            matches!(
                error,
                WalError::Log(fanwal::Error::OutOfOrder {
                    offset: 1,
                    expected: 0
                })
            ),
            "{error}"
        );
        append_all(&wal, [entry(1, 0, 10)]).await;
        assert_eq!(wal.last_offset(), 0);
        let failed = appended_crc(Err(fanwal::Error::DiskFull), 1).unwrap_err();
        assert!(matches!(failed, WalError::Log(fanwal::Error::DiskFull)));
        wal.close().await.unwrap();
    });
}

/// The hooks only log what happens to the log: fanwal recovers from a failed
/// write by itself, and a log that stopped for good fails every call.
#[test]
fn test_shard_hooks_log_what_happens_to_the_log() {
    use fanwal::Hooks;

    let logs = oxia_db::tests::CapturedLogs::new(tracing::Level::INFO);
    run("hooks", async |_, _| {
        let hooks = ShardHooks::new(NAMESPACE, 0, fail_flush());
        let flushed = hooks.before_trim(0).await.unwrap_err();
        assert_eq!(flushed.to_string(), "the store failed");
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

/// An entry that isn't a `LogEntry` has no term.
#[test]
fn test_shard_log_highest_entry_of_term_fails_on_an_undecodable_entry() {
    run("undecodable", async |_, dir| {
        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        wal.append(0, &[0xff]).await.unwrap();
        let error = wal.highest_entry_of_term(1).await.unwrap_err();
        assert!(
            matches!(error, WalError::Decode { offset: 0, .. }),
            "{error}"
        );
        wal.close().await.unwrap();
    });
}
