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

use buffa::Message;
use oxia_proto::replication::LogEntry;

use super::*;
use crate::tests::{append_entries, entry, expected, open, read_forward, run, temp_dir};

#[test]
fn test_reader_read_next() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..5, "A").await;
        assert_eq!(
            read_forward(&wal, INVALID_OFFSET).await,
            expected(0..5, "A")
        );
        assert_eq!(read_forward(&wal, 2).await, expected(3..5, "A"));
        wal.close().await.unwrap();
    });
}

#[test]
fn test_reader_sees_only_synced_entries() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..2, "A").await;
        let held = wal.hold_syncs().await;
        wal.append_async(&entry(2, "A-2"), None).await.unwrap();
        let reader = wal.reader(1).unwrap();
        assert!(!reader.has_next());
        drop((reader, held));
        wal.sync().await.unwrap();
        assert!(wal.reader(1).unwrap().has_next());
        wal.close().await.unwrap();
    });
}

#[test]
fn test_reader_read_next_returns_crc() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        let mut crcs = Vec::new();
        for offset in 0..3 {
            crcs.push(wal.append(&entry(offset, "A")).await.unwrap());
        }
        let mut reader = wal.reader(INVALID_OFFSET).unwrap();
        let mut buf = Vec::new();
        let mut previous = 0;
        for crc in crcs {
            let record = reader.read_next(&mut buf).await.unwrap();
            assert_eq!((record.previous_crc, record.payload_crc), (previous, crc));
            previous = crc;
        }
        let error = reader.read_next(&mut buf).await.unwrap_err();
        assert!(
            matches!(error, WalError::OffsetOutOfRange { offset: 3, .. }),
            "{error}"
        );
        wal.close().await.unwrap();
    });
}

#[test]
fn test_reader_read_next_fails_when_closed() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..2, "A").await;
        let mut reader = wal.reader(INVALID_OFFSET).unwrap();
        reader.close();
        assert!(!reader.has_next());
        let mut buf = Vec::new();
        assert!(matches!(
            reader.read_next(&mut buf).await,
            Err(WalError::ReaderClosed)
        ));
        assert!(format!("{reader:?}").contains("closed: true"));
        wal.close().await.unwrap();
    });
}

#[test]
fn test_reverse_reader() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..4, "A").await;
        let mut reader = wal.reverse_reader();
        let mut buf = Vec::new();
        let mut offsets = Vec::new();
        while reader.has_next() {
            let record = reader.read_next(&mut buf).await.unwrap();
            offsets.push(LogEntry::decode_from_slice(record.payload).unwrap().offset);
        }
        assert_eq!(offsets, vec![3, 2, 1, 0]);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_reverse_reader_read_next_fails_on_empty_wal() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        let mut reader = wal.reverse_reader();
        assert!(!reader.has_next());
        let mut buf = Vec::new();
        assert!(reader.read_next(&mut buf).await.is_err());
        wal.close().await.unwrap();
    });
}

#[test]
fn test_reader_fails_before_the_first_entry() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        wal.append_async(&entry(10, "A"), None).await.unwrap();
        wal.sync().await.unwrap();
        let error = wal.reader(5).unwrap_err();
        assert!(
            matches!(
                error,
                WalError::Trimmed {
                    offset: 6,
                    first: 10
                }
            ),
            "{error}"
        );
        assert!(wal.reader(9).is_ok());
        wal.close().await.unwrap();
    });
}
