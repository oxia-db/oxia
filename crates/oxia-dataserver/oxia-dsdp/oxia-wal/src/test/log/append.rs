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

use oxia_checksum::Checksum;

use super::*;
use crate::tests::{
    OPTIONS, append_entries, entry, expected, open, read_forward, run, segment_files, temp_dir,
};
use crate::{Options, Wal};

#[test]
fn test_wal_append() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        let mut previous = 0;
        for offset in 0..3 {
            let appended = entry(offset, "A");
            let crc = wal.append(&appended).await.unwrap();
            assert_eq!(
                crc,
                Checksum(previous).update(&appended.encode_to_vec()).value()
            );
            previous = crc;
        }
        assert_eq!(wal.last_offset(), 2);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_append_async_waits_for_a_sync() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        let crcs: Vec<_> = {
            let mut crcs = Vec::new();
            for offset in 0..3 {
                crcs.push(wal.append_async(&entry(offset, "A"), None).await.unwrap());
            }
            crcs
        };
        assert_eq!((wal.first_offset(), wal.last_offset()), (0, -1));
        wal.sync_to(1).await.unwrap();
        assert_eq!(wal.last_offset(), 2);
        assert!(crcs.iter().all(|crc| crc.crc().is_some()));
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_append_rejects_negative_offset() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        let error = wal.append_async(&entry(-1, "A"), None).await.unwrap_err();
        assert!(
            matches!(error, WalError::InvalidOffset { offset: -1 }),
            "{error}"
        );
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_append_rejects_wrong_offset() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..2, "A").await;
        let error = wal.append_async(&entry(5, "A"), None).await.unwrap_err();
        assert!(
            matches!(
                error,
                WalError::InvalidNextOffset {
                    offset: 5,
                    expected: 2
                }
            ),
            "{error}"
        );
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_append_rejects_empty_entry() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        let error = wal
            .append_async(&LogEntry::default(), None)
            .await
            .unwrap_err();
        assert!(matches!(error, WalError::EmptyPayload), "{error}");
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_append_rejects_entry_larger_than_segment() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        let large = "x".repeat(OPTIONS.segment_size as usize);
        let error = wal.append_async(&entry(0, &large), None).await.unwrap_err();
        assert!(matches!(error, WalError::EntryTooLarge { .. }), "{error}");
        append_entries(&wal, 0..1, "A").await;
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_append_async_with_previous_crc() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        wal.append_async(&entry(10, "A"), Some(1234)).await.unwrap();
        wal.sync().await.unwrap();
        let mut buf = Vec::new();
        let record = wal.read(10, &mut buf).await.unwrap();
        assert_eq!(record.previous_crc, 1234);
        assert_eq!((wal.first_offset(), wal.last_offset()), (10, 10));
        wal.close().await.unwrap();

        let wal = open(dir.path()).await;
        assert_eq!((wal.first_offset(), wal.last_offset()), (10, 10));
        append_entries(&wal, 11..12, "A").await;
        assert_eq!(
            read_forward(&wal, 9).await,
            vec!["A".to_owned(), "A-11".to_owned()]
        );
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_append_after_clear_at_zero() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..3, "A").await;
        wal.clear().await.unwrap();
        append_entries(&wal, 0..2, "B").await;
        assert_eq!(
            read_forward(&wal, INVALID_OFFSET).await,
            expected(0..2, "B")
        );
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_rollover() {
    let dir = temp_dir();
    let payload = "x".repeat(1000);
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..150, &payload).await;
        assert_eq!(
            read_forward(&wal, INVALID_OFFSET).await,
            expected(0..150, &payload)
        );
        wal.close().await.unwrap();
    });
    assert!(segment_files(dir.path()).len() > 1);
}

#[test]
fn test_wal_without_sync_data() {
    let dir = temp_dir();
    run(async |_| {
        let options = Options {
            sync_data: false,
            ..OPTIONS
        };
        let wal = Wal::open(dir.path(), options, &[]).await.unwrap();
        append_entries(&wal, 0..100, &"x".repeat(1000)).await;
        assert_eq!(wal.last_offset(), 99);
        wal.close().await.unwrap();
    });
}
