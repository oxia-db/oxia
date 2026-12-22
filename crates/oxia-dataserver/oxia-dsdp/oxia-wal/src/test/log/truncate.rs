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

use super::*;
use crate::tests::{append_entries, entry, expected, open, read_forward, run, temp_dir};

#[test]
fn test_wal_truncate() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..5, "A").await;
        assert_eq!(wal.truncate(2).await.unwrap(), 2);
        assert_eq!((wal.first_offset(), wal.last_offset()), (0, 2));
        assert_eq!(
            read_forward(&wal, INVALID_OFFSET).await,
            expected(0..3, "A")
        );
        append_entries(&wal, 3..5, "B").await;
        assert_eq!(read_forward(&wal, 2).await, expected(3..5, "B"));
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_truncate_keeps_crc_chain() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..5, "A").await;
        wal.truncate(2).await.unwrap();
        let mut buf = Vec::new();
        let kept = wal.read(2, &mut buf).await.unwrap().payload_crc;
        append_entries(&wal, 3..4, "B").await;
        assert_eq!(wal.read(3, &mut buf).await.unwrap().previous_crc, kept);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_truncate_clear() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..5, "A").await;
        assert_eq!(wal.truncate(INVALID_OFFSET).await.unwrap(), INVALID_OFFSET);
        assert_eq!((wal.first_offset(), wal.last_offset()), (-1, -1));
        append_entries(&wal, 0..1, "B").await;
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_truncate_below_the_first_entry() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        wal.append_async(&entry(10, "A"), Some(7)).await.unwrap();
        append_entries(&wal, 11..13, "A").await;
        assert_eq!(wal.truncate(5).await.unwrap(), INVALID_OFFSET);
        assert_eq!((wal.first_offset(), wal.last_offset()), (-1, -1));
        wal.append_async(&entry(20, "B"), Some(9)).await.unwrap();
        wal.sync().await.unwrap();
        assert_eq!((wal.first_offset(), wal.last_offset()), (20, 20));
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_truncate_rejects_offset_past_last_entry() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..3, "A").await;
        let error = wal.truncate(5).await.unwrap_err();
        assert!(
            matches!(
                error,
                WalError::OffsetOutOfRange {
                    offset: 5,
                    first: 0,
                    last: 2
                }
            ),
            "{error}"
        );
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_truncate_of_an_empty_log() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        assert_eq!(wal.truncate(3).await.unwrap(), INVALID_OFFSET);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_truncate_waits_for_the_appends_before_it() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        for offset in 0..5 {
            wal.append_async(&entry(offset, "A"), None).await.unwrap();
        }
        assert_eq!(wal.truncate(3).await.unwrap(), 3);
        assert_eq!(wal.last_offset(), 3);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_clear() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..5, "A").await;
        wal.clear().await.unwrap();
        assert_eq!((wal.first_offset(), wal.last_offset()), (-1, -1));
        wal.append_async(&entry(42, "B"), Some(5)).await.unwrap();
        wal.sync().await.unwrap();
        assert_eq!(read_forward(&wal, 41).await, vec!["B".to_owned()]);
        wal.close().await.unwrap();

        let wal = open(dir.path()).await;
        assert_eq!((wal.first_offset(), wal.last_offset()), (42, 42));
        wal.close().await.unwrap();
    });
}
