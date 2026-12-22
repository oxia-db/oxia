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

use std::fs;
use std::ops::Range;
use std::path::{Path, PathBuf};

use buffa::Message;
use oxia_checksum::Checksum;
use oxia_proto::io::oxia::proto::v1::{PutRequest, WriteRequest};
use oxia_proto::proto::__buffa::oneof::log_entry_value;
use oxia_proto::proto::{LogEntryValue, WriteRequests};
use oxia_proto::replication::LogEntry;
use oxia_rt::Runtime;
use tempfile::TempDir;

use crate::{INVALID_OFFSET, Options, Wal, WalError};

pub(crate) const SEGMENT_SIZE: u32 = 64 * 1024;

pub(crate) const OPTIONS: Options = Options {
    segment_size: SEGMENT_SIZE,
    sync_data: true,
    memory_limit: 1024 * 1024,
};

const GO_LOGS_DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../../oxiad/dataserver/wal/testdata/default"
);

const GO_LOG_TIMESTAMP: u64 = 1_767_225_600_000;

const RECORD_HEADER_SIZE: usize = 12;

pub(crate) fn run<T>(test: impl AsyncFnOnce(Runtime) -> T) -> T {
    Runtime::block_on_compio(|runtime| test(runtime)).expect("compio starts")
}

pub(crate) fn temp_dir() -> TempDir {
    tempfile::tempdir().expect("a temporary directory")
}

pub(crate) async fn open(dir: &Path) -> Wal {
    Wal::open(dir, OPTIONS, &[]).await.unwrap()
}

pub(crate) fn entry(offset: i64, value: &str) -> LogEntry {
    LogEntry {
        term: 1,
        offset,
        value: value.as_bytes().to_vec(),
        ..Default::default()
    }
}

pub(crate) async fn append_entries(wal: &Wal, offsets: Range<i64>, payload: &str) {
    for i in offsets {
        wal.append(&entry(i, &format!("{payload}-{i}")))
            .await
            .unwrap();
    }
}

pub(crate) fn expected(offsets: Range<i64>, payload: &str) -> Vec<String> {
    offsets.map(|i| format!("{payload}-{i}")).collect()
}

pub(crate) async fn value(wal: &Wal, offset: i64) -> String {
    let mut buf = Vec::new();
    let record = wal.read(offset, &mut buf).await.unwrap();
    let entry = LogEntry::decode_from_slice(record.payload).unwrap();
    assert_eq!(entry.offset, offset);
    String::from_utf8(entry.value).unwrap()
}

pub(crate) async fn read_forward(wal: &Wal, after: i64) -> Vec<String> {
    let mut reader = wal.reader(after).unwrap();
    let mut buf = Vec::new();
    let mut values = Vec::new();
    while reader.has_next() {
        let record = reader.read_next(&mut buf).await.unwrap();
        let entry = LogEntry::decode_from_slice(record.payload).unwrap();
        values.push(String::from_utf8(entry.value).unwrap());
    }
    values
}

pub(crate) fn segment_files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".txnx"))
        .collect();
    names.sort_by_key(|name| name.trim_end_matches(".txnx").parse::<u64>().unwrap());
    names
}

fn go_log_entry(offset: i64) -> LogEntry {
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
        timestamp: GO_LOG_TIMESTAMP + offset as u64,
        ..Default::default()
    }
}

fn go_log(shard: usize) -> PathBuf {
    Path::new(GO_LOGS_DIR).join(format!("shard-{shard}"))
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
    }
}

fn records(segment: &[u8]) -> (&[u8], Vec<u32>) {
    let mut positions = Vec::new();
    let mut at = 0;
    while at + 4 <= segment.len() {
        let size = u32::from_be_bytes(segment[at..at + 4].try_into().unwrap()) as usize;
        if size == 0 {
            break;
        }
        positions.push(u32::try_from(at).unwrap());
        at += RECORD_HEADER_SIZE + size;
    }
    (&segment[..at], positions)
}

fn index_file(positions: &[u32]) -> Vec<u8> {
    let positions: Vec<u8> = positions.iter().flat_map(|p| p.to_be_bytes()).collect();
    let mut file = Checksum(0)
        .update(&positions)
        .value()
        .to_be_bytes()
        .to_vec();
    file.extend_from_slice(&positions);
    file
}

#[test]
fn test_wal_reads_the_go_log() {
    let dir = temp_dir();
    copy_dir(&go_log(0), dir.path());
    run(async |_| {
        let wal = open(dir.path()).await;
        assert_eq!((wal.first_offset(), wal.last_offset()), (0, 19));
        let mut reader = wal.reader(INVALID_OFFSET).unwrap();
        let (mut buf, mut previous_crc) = (Vec::new(), 0);
        for offset in 0..20 {
            let record = reader.read_next(&mut buf).await.unwrap();
            assert_eq!(
                record.payload,
                go_log_entry(offset).encode_to_vec(),
                "{offset}"
            );
            assert_eq!(record.previous_crc, previous_crc, "{offset}");
            assert_eq!(
                record.payload_crc,
                Checksum(previous_crc).update(record.payload).value()
            );
            previous_crc = record.payload_crc;
        }
        assert!(!reader.has_next());
        wal.append(&go_log_entry(20)).await.unwrap();
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_writes_the_records_of_the_go_log() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        for offset in 0..20 {
            wal.append(&go_log_entry(offset)).await.unwrap();
        }
        wal.close().await.unwrap();
    });
    let mut go = Vec::new();
    for name in segment_files(&go_log(0)) {
        go.extend_from_slice(records(&fs::read(go_log(0).join(name)).unwrap()).0);
    }
    let written = fs::read(dir.path().join("0.txnx")).unwrap();
    assert_eq!(written.len(), SEGMENT_SIZE as usize + 1);
    assert_eq!(records(&written).0, go);
    assert!(written[go.len()..].iter().all(|byte| *byte == 0));
}

#[test]
fn test_wal_writes_the_index_of_the_go_log() {
    let go = fs::read(go_log(0).join("0.txnx")).unwrap();
    let (_, positions) = records(&go);
    assert_eq!(
        fs::read(go_log(0).join("0.idxx")).unwrap(),
        index_file(&positions)
    );

    let dir = temp_dir();
    let payload = "x".repeat(1000);
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..100, &payload).await;
        wal.close().await.unwrap();
    });
    let segments = segment_files(dir.path());
    assert!(segments.len() > 1, "{segments:?}");
    let sealed = fs::read(dir.path().join(&segments[0])).unwrap();
    let (_, positions) = records(&sealed);
    assert_eq!(
        fs::read(dir.path().join("0.idxx")).unwrap(),
        index_file(&positions)
    );
}

#[test]
fn test_wal_open_rejects_the_format_before_txnx() {
    let dir = temp_dir();
    copy_dir(&go_log(1), dir.path());
    run(async |_| {
        let error = Wal::open(dir.path(), OPTIONS, &[]).await.unwrap_err();
        assert!(
            matches!(
                error,
                WalError::Open {
                    source: fanwal::Error::UnsupportedFormat { .. },
                    ..
                }
            ),
            "{error}"
        );
    });
}
