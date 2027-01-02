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
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Once;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use buffa::Message;
use fanwal::{Log as Wal, Permits};
use oxia_ds_db::tests::CLOSE_GRACE;
use oxia_ds_db::{Factory, FactoryConfig, INVALID_OFFSET};
use oxia_proto::io::oxia::proto::v1::{PutRequest, WriteRequest};
use oxia_proto::proto::__buffa::oneof::log_entry_value;
use oxia_proto::proto::{LogEntryValue, WriteRequests};
use oxia_proto::replication::EntryId;

use crate::DEFAULT_SEGMENT_SIZE;
use crate::log::Log;
use crate::log::*;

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
        static LEFT: Once = Once::new();
        LEFT.call_once(|| remove_left(&base, Duration::from_secs(24 * 60 * 60)));
        let dir = base.join(format!("oxia-ds-shard-{name}-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

/// Removes from `base` the directories of the tests of processes that are gone, which were killed or panicked twice.
/// Only those older than `age`: a process that isn't here can run in another container, which shares `base`.
fn remove_left(base: &Path, age: Duration) {
    if !Path::new("/proc/self").exists() {
        return;
    }
    for entry in fs::read_dir(base).into_iter().flatten().flatten() {
        let name = entry.file_name();
        // Its last two parts are the process and a number
        let Some(rest) = name
            .to_str()
            .and_then(|name| name.strip_prefix("oxia-ds-shard-"))
        else {
            continue;
        };
        let Some(Ok(pid)) = rest.rsplit('-').nth(1).map(str::parse::<u32>) else {
            continue;
        };
        let modified = entry.metadata().and_then(|metadata| metadata.modified());
        let is_old = modified.is_ok_and(|at| at.elapsed().is_ok_and(|since| since >= age));
        if is_old && !Path::new(&format!("/proc/{pid}")).exists() {
            let _ = fs::remove_dir_all(entry.path());
        }
    }
}

/// The directories of a process that is gone go, once they are old, and those of one that runs stay. On Linux
/// alone: `/proc` tells which run, and nothing goes without it.
#[cfg(target_os = "linux")]
#[test]
fn test_the_directories_that_tests_left_are_removed() {
    let base = TempDir::new("left");
    // No process has this number: Linux gives none above 2^22
    let names = [
        "oxia-ds-shard-a-name-4294967295-3".to_owned(),
        format!("oxia-ds-shard-a-name-{}-3", std::process::id()),
        "another-4294967295-3".to_owned(),
    ];
    for name in &names {
        fs::create_dir(base.0.join(name)).unwrap();
    }
    let are_there = || names.each_ref().map(|name| base.0.join(name).exists());
    remove_left(&base.0, Duration::from_secs(60));
    assert_eq!(are_there(), [true, true, true]);
    remove_left(&base.0, Duration::ZERO);
    assert_eq!(are_there(), [false, true, true]);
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
        ..LogConfig::default()
    }
}

/// The logs of `config`, but they keep no entry that is applied: they trim as often as they can,
/// every 500 ms.
pub fn without_retention(config: LogConfig) -> LogConfig {
    LogConfig {
        retention: Duration::ZERO,
        ..config
    }
}

/// The databases in `data_dir` of `fs`, with a cache of their own, which is empty.
pub fn databases<F: Fs>(fs: F, data_dir: impl Into<PathBuf>) -> Rc<Factory<F>> {
    let config = FactoryConfig {
        data_dir: data_dir.into(),
        cache_size_mb: 1,
        close_grace: CLOSE_GRACE,
        ..FactoryConfig::default()
    };
    Rc::new(Factory::new(fs, config))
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

/// Runs `test` with a directory of its own.
pub async fn run<F: Future<Output = ()>>(name: &str, test: impl FnOnce(PathBuf) -> F) {
    let dir = TempDir::new(name);
    test(dir.0.clone()).await;
}

impl Log {
    /// fanwal's own handle, for a test that does with the log what no part of the shard does.
    pub(crate) fn wal(&self) -> &Wal {
        &self.wal
    }
}

/// The log of `shard` of `namespace` in `config`, whose database applied the entries up to
/// `applied_offset`.
pub(crate) async fn open_log(
    config: &LogConfig,
    namespace: &str,
    shard: i64,
    applied_offset: i64,
) -> Result<Log, ShardError> {
    let applied = WatchedOffset::at(applied_offset);
    let buffer = log_buffer();
    let nothing = async || Ok(());
    let committed = WatchedOffset::at(applied_offset);
    Log::open(
        config, &buffer, namespace, shard, &applied, &committed, nothing,
    )
    .await
}

/// Opens the log of `shard` in `dir`, whose database applied the entries up
/// to `applied_offset`.
pub async fn open(dir: &Path, shard: i64, applied_offset: i64) -> Result<Wal, ShardError> {
    let config = log_config_with(dir, SEGMENT_SIZE);
    let log = open_log(&config, NAMESPACE, shard, applied_offset).await?;
    Ok(log.wal().clone())
}

/// A log in `dir` that no trimmer has, for the test of one: it trims up to `expired`, after `before_trim`.
pub(crate) async fn open_trimmed_to(
    dir: &Path,
    expired: &WatchedOffset,
    before_trim: impl AsyncFn() -> io::Result<()> + 'static,
) -> Wal {
    let hooks = ShardHooks {
        namespace: NAMESPACE.to_owned(),
        shard: 0,
        before_trim,
    };
    let log = Wal::builder(dir).format(LOG_FORMAT);
    let log = log.segment_size(SEGMENT_SIZE).commit_watch(expired.watch());
    log.hooks(hooks).open().await.unwrap()
}

/// Waits until `condition` holds.
pub async fn eventually(mut condition: impl FnMut() -> bool) {
    for _ in 0..1000 {
        if condition() {
            return;
        }
        oxia_rt::sleep(Duration::from_millis(10)).await;
    }
    panic!("the condition never held");
}

/// Appends `entry` to `wal`, at its own offset.
pub fn append(wal: &Wal, entry: &LogEntry) -> fanwal::Append {
    wal.append(entry.offset as u64, &entry.encode_to_vec())
}

/// Appends `entries` to `wal`, and waits for them to be durable.
pub async fn append_all(wal: &Wal, entries: impl IntoIterator<Item = LogEntry>) {
    for entry in entries {
        append(wal, &entry).await.unwrap();
    }
}

/// The entry at `offset` of `wal`, which holds it.
pub async fn entry_at(wal: &Wal, offset: i64) -> fanwal::Entry {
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
#[compio::test]
async fn test_shard_log_writes_the_go_wal_bytes() {
    run("golden", async |dir| {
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
    })
    .await;
}

/// A log reads the logs that the Go WAL wrote, the one with a segment of the
/// format before V1 included, with their CRCs.
#[compio::test]
async fn test_shard_log_reads_the_go_wal() {
    run("go-logs", async |dir| {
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
    })
    .await;
}

/// A log that the Go WAL wrote takes appends in its format: each new record is
/// a V1 record, chained after the CRC of the last entry that Go wrote, and the
/// whole log reads back, Go's entries and the new ones.
#[compio::test]
async fn test_shard_log_appends_to_a_go_wal_in_its_format() {
    run("go-append", async |dir| {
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
    })
    .await;
}

/// The CRCs that a log gives its entries are those of the Go WAL: an entry
/// read back has the CRC that its append resolved to, chained after the one
/// before.
#[compio::test]
async fn test_shard_log_chains_the_crcs() {
    run("crcs", async |dir| {
        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        let mut previous = 0;
        for offset in 0..5 {
            let meta = append(&wal, &go_log_entry(offset)).await.unwrap();
            assert_eq!(meta.previous_checksum, Some(previous));
            previous = meta.checksum.unwrap();
            assert_eq!(entry_at(&wal, offset).await.meta(), meta);
        }
        wal.close().await.unwrap();
    })
    .await;
}

/// A truncation never drops an entry that a quorum committed.
#[compio::test]
async fn test_shard_log_truncate_keeps_the_committed_entries() {
    run("truncate", async |dir| {
        let config = log_config_with(&dir, SEGMENT_SIZE);
        let [applied, committed] = [(); 2].map(|()| WatchedOffset::at(INVALID_OFFSET));
        let (buffer, nothing) = (log_buffer(), async || Ok(()));
        let opened = Log::open(
            &config, &buffer, NAMESPACE, 0, &applied, &committed, nothing,
        );
        let log = opened.await.unwrap();
        append_all(log.wal(), (0..10).map(|o| entry(1, o, 10))).await;
        committed.set(5);
        let below = log.truncate(3).await.unwrap_err();
        assert!(matches!(below, fanwal::Error::BelowCommit { commit: 5 }));
        assert_eq!(log.last_offset(), 9);
        log.truncate(6).await.unwrap();
        assert_eq!(log.last_offset(), 6);
        let past = log.truncate(9).await.unwrap_err();
        assert!(matches!(past, fanwal::Error::OutOfRange { .. }));
        log.close().await.unwrap();
    })
    .await;
}

/// The entries that the database applied stay in the log for the retention, whatever is applied after them,
/// and then go with their segment. Those that aren't committed stay, however old they are.
#[compio::test]
async fn test_shard_log_keeps_the_applied_entries_for_the_retention() {
    run("retention", async |dir| {
        let config = LogConfig {
            // Shorter than the time between two passes, which is the shortest
            retention: Duration::from_millis(10),
            ..log_config_with(&dir, SEGMENT_SIZE)
        };
        let applied = WatchedOffset::at(INVALID_OFFSET);
        let committed = WatchedOffset::at(INVALID_OFFSET);
        let (buffer, nothing) = (log_buffer(), async || Ok(()));
        let opened = Log::open(
            &config, &buffer, NAMESPACE, 0, &applied, &committed, nothing,
        );
        let log = opened.await.unwrap();
        // Seven to a segment: the first twenty of an hour ago, the others of an hour later
        let (now, hour) = (oxia_rt::now_millis(), 3_600_000);
        let entries = (0..40).map(|offset| LogEntry {
            timestamp: if offset < 20 { now - hour } else { now + hour },
            ..entry(1, offset, 8 * 1024)
        });
        append_all(log.wal(), entries).await;

        // The second segment has entries that aren't committed yet, and so not applied
        committed.set(9);
        applied.set(9);
        eventually(|| log.start_offset() > 0).await;
        assert_eq!(log.start_offset(), 7);
        committed.set(39);
        applied.set(39);
        eventually(|| log.start_offset() > 7).await;
        assert_eq!(log.start_offset(), 14);
        // Two more passes
        oxia_rt::sleep(Duration::from_millis(1200)).await;
        assert_eq!(log.start_offset(), 14);
        log.close().await.unwrap();
    })
    .await;
}

/// The log removes the segments that are past the retention once what comes before a trim is done, and
/// none while that fails.
#[compio::test]
async fn test_shard_log_trims_the_applied_segments_after_before_trim() {
    for fails in [false, true] {
        run("trim", async |dir| {
            let config = without_retention(log_config_with(&dir, SEGMENT_SIZE));
            let applied = WatchedOffset::at(INVALID_OFFSET);
            let committed = WatchedOffset::at(INVALID_OFFSET);
            let calls = Rc::new(Cell::new(0));
            let called = Rc::clone(&calls);
            let before_trim = async move || {
                called.set(called.get() + 1);
                match fails {
                    true => Err(io::Error::other("a failure")),
                    false => Ok(()),
                }
            };
            let buffer = log_buffer();
            let opened = Log::open(
                &config,
                &buffer,
                NAMESPACE,
                0,
                &applied,
                &committed,
                before_trim,
            );
            let log = opened.await.unwrap();
            append_all(log.wal(), (0..40).map(|offset| entry(1, offset, 8 * 1024))).await;
            assert_eq!((log.start_offset(), calls.get()), (0, 0));
            committed.set(39);
            applied.set(39);
            eventually(|| calls.get() > 0).await;
            if fails {
                oxia_rt::sleep(Duration::from_millis(100)).await;
                assert_eq!(log.start_offset(), 0);
            } else {
                eventually(|| log.start_offset() > 0).await;
            }
            log.close().await.unwrap();
        })
        .await;
    }
}

/// A log that ends before the entries that the database holds, as after a
/// snapshot, starts over after them.
#[compio::test]
async fn test_wal_open_starts_over_a_log_behind_the_database() {
    run("behind", async |dir| {
        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        append_all(&wal, (0..5).map(|o| entry(1, o, 10))).await;
        wal.close().await.unwrap();
        let wal = open(&dir, 0, 20).await.unwrap();
        assert_eq!((wal.first_offset(), wal.head()), (21, 21));
        append_all(&wal, [entry(2, 21, 10)]).await;
        assert_eq!((wal.first_offset(), wal.head()), (21, 22));
        wal.close().await.unwrap();
    })
    .await;
}

/// A log that starts over chains its first entry after the CRC that it gets with its
/// offset, as after a snapshot, and never starts at a committed entry.
#[compio::test]
async fn test_shard_log_starts_over_at_an_offset_after_a_crc() {
    run("start-at", async |dir| {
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
    })
    .await;
}

/// Of a tail that a crash cut short, a log discards what is past the commit
/// offset, and fails on damage up to it.
#[compio::test]
async fn test_wal_open_discards_a_damaged_tail_past_the_commit_offset() {
    run("damaged", async |dir| {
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
            matches!(
                corrupt,
                ShardError::LogFailed(fanwal::Error::Corrupt { .. })
            ),
            "{corrupt}"
        );

        let wal = open(&dir, 0, 5).await.unwrap();
        assert_eq!(wal.head(), 9);
        wal.close().await.unwrap();
    })
    .await;
}

#[test]
fn test_shard_dir_rejects_an_invalid_namespace() {
    let dir = TempDir::new("namespace");
    let config = log_config(&dir.0);
    let error = crate::log::shard_dir(&config, "../escape", 0).unwrap_err();
    assert!(matches!(error, ShardError::NamespaceInvalid(_)), "{error}");
    assert_eq!(
        crate::log::shard_dir(&config, NAMESPACE, 3).unwrap(),
        dir.0.join("default/shard-3")
    );
}

/// The log refuses an entry at another offset than its own: one before it failed,
/// or is missing. It takes no offset, and the next one is as it was.
#[compio::test]
async fn test_shard_log_append_refuses_another_offset_than_the_next() {
    run("out-of-order", async |dir| {
        let config = log_config_with(&dir, SEGMENT_SIZE);
        let opened = open_log(&config, NAMESPACE, 0, INVALID_OFFSET).await;
        let log = opened.unwrap();
        let error = log.append(&entry(1, 1, 10)).await.unwrap_err();
        let expected = fanwal::Error::OutOfOrder {
            offset: 1,
            expected: 0,
        };
        assert_eq!(error.to_string(), expected.to_string());
        log.append(&entry(1, 0, 10)).await.unwrap();
        assert_eq!(log.last_offset(), 0);
        log.close().await.unwrap();
    })
    .await;
}

/// The files of a log that isn't open go, and it opens again, empty. There can be none to remove,
/// nor any of its namespace.
#[compio::test]
async fn test_remove_log_removes_its_files() {
    run("remove", async |dir| {
        let config = log_config_with(&dir, SEGMENT_SIZE);
        Log::remove(&config, NAMESPACE, 0).await.unwrap();
        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        append_all(&wal, (0..3).map(|o| entry(1, o, 10))).await;
        wal.close().await.unwrap();
        for _ in 0..2 {
            Log::remove(&config, NAMESPACE, 0).await.unwrap();
            assert!(!shard_dir(&dir, 0).exists());
        }
        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        assert_eq!(wal.head(), 0);
        wal.close().await.unwrap();

        let err = Log::remove(&config, "../other", 0).await.unwrap_err();
        assert!(matches!(err, ShardError::NamespaceInvalid(_)), "{err}");
    })
    .await;
}

/// The files of a log go with it, also those of one that can't delete itself any more.
#[compio::test]
async fn test_delete_log_removes_its_files() {
    run("delete", async |dir| {
        for (shard, closed) in [(0, false), (1, true)] {
            let config = log_config_with(&dir, SEGMENT_SIZE);
            let log = open_log(&config, NAMESPACE, shard, INVALID_OFFSET).await;
            let log = log.unwrap();
            append_all(log.wal(), (0..3).map(|o| entry(1, o, 10))).await;
            if closed {
                log.wal().clone().close().await.unwrap();
            }
            assert!(shard_dir(&dir, shard).exists());
            log.delete().await.unwrap();
            assert!(!shard_dir(&dir, shard).exists(), "closed: {closed}");
        }
    })
    .await;
}

/// A log that ends before the entries that the database applied says so as it starts over after them.
#[compio::test]
async fn a_log_that_ends_before_the_database_says_so() {
    let logs = oxia_ds_db::tests::CapturedLogs::new(tracing::Level::INFO);
    run("before", async |dir| {
        let wal = open(&dir, 0, INVALID_OFFSET).await.unwrap();
        append_all(&wal, (0..3).map(|o| entry(1, o, 10))).await;
        wal.close().await.unwrap();
        assert_eq!(LogConfig::default().segment_size, DEFAULT_SEGMENT_SIZE);
        let config = log_config_with(&dir, SEGMENT_SIZE);
        let log = open_log(&config, NAMESPACE, 0, 9).await.unwrap();
        assert_eq!((log.wal().first_offset(), log.wal().head()), (10, 10));
        assert_eq!((log.applied_offset(), log.applied().get()), (9, 9));
        log.close().await.unwrap();
    })
    .await;
    let logged = logs.lines("The wal ends before the database");
    assert!(logged[0].contains("head=3 next_offset=10"), "{logged:?}");
}
