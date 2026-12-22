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

use std::path::Path;

use super::*;
use crate::tests::{OPTIONS, append_entries, entry, expected, open, read_forward, run, temp_dir};

#[test]
fn test_wal_open_empty() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        assert_eq!((wal.first_offset(), wal.last_offset()), (-1, -1));
        assert!(!wal.is_failed());
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_reopen() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..5, "A").await;
        wal.close().await.unwrap();

        let wal = open(dir.path()).await;
        assert_eq!((wal.first_offset(), wal.last_offset()), (0, 4));
        assert_eq!(
            read_forward(&wal, INVALID_OFFSET).await,
            expected(0..5, "A")
        );
        append_entries(&wal, 5..7, "A").await;
        assert_eq!(read_forward(&wal, 4).await, expected(5..7, "A"));
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_max_entry_size() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        assert_eq!(wal.max_entry_size(), OPTIONS.segment_size as usize - 12);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_fails_when_closed() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..1, "A").await;
        wal.close().await.unwrap();
        wal.close().await.unwrap();
        assert!(matches!(
            wal.append(&entry(1, "B")).await,
            Err(WalError::Closed)
        ));
        assert!(matches!(
            wal.append_async(&entry(1, "B"), None).await,
            Err(WalError::Closed)
        ));
        assert!(matches!(wal.sync_to(1).await, Err(WalError::Closed)));
        assert!(matches!(wal.truncate(0).await, Err(WalError::Closed)));
        assert!(matches!(wal.clear().await, Err(WalError::Closed)));
        let mut buf = Vec::new();
        assert!(matches!(wal.read(0, &mut buf).await, Err(WalError::Closed)));
        assert!(matches!(wal.delete().await, Err(WalError::Closed)));
    });
}

#[test]
fn test_wal_delete() {
    let dir = temp_dir();
    let path = dir.path().join("shard");
    run(async |_| {
        let wal = open(&path).await;
        append_entries(&wal, 0..3, "A").await;
        wal.delete().await.unwrap();
        assert!(!path.exists());
    });
}

#[test]
fn test_wal_open_fails_on_options_that_cant_work() {
    let dir = temp_dir();
    run(async |_| {
        let options = Options {
            segment_size: 1000,
            ..OPTIONS
        };
        let error = Wal::open(dir.path(), options, &[]).await.unwrap_err();
        assert!(matches!(error, WalError::Open { .. }), "{error}");
    });
}

#[test]
fn test_wal_open_fails_when_the_directory_is_a_file() {
    let dir = temp_dir();
    let path = dir.path().join("file");
    std::fs::write(&path, b"x").unwrap();
    run(async |_| {
        let error = Wal::open(&path, OPTIONS, &[]).await.unwrap_err();
        assert!(matches!(error, WalError::Io { .. }), "{error}");
        assert!(
            error.to_string().starts_with("failed to open the wal"),
            "{error}"
        );
    });
}

#[test]
fn test_wal_debug_shows_its_offsets() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..2, "A").await;
        let debug = format!("{wal:?}");
        assert!(debug.contains("first_offset: 0"), "{debug}");
        assert!(debug.contains("last_synced: 1"), "{debug}");
        wal.close().await.unwrap();
    });
}

#[test]
fn test_offset_saturates_past_i64() {
    assert_eq!(offset(u64::MAX), i64::MAX);
    assert_eq!(offset(7), 7);
}

#[test]
fn test_chunk_size_takes_large_chunks_only_when_they_fit() {
    assert_eq!(chunk_size(64 * 1024 * 1024), LARGE_CHUNK);
    assert_eq!(chunk_size(256 * 1024), BLOCK);
    assert_eq!(chunk_size(64 * 1024), BLOCK);
}

#[test]
fn test_map_error_names_the_errors_of_the_go_log() {
    let path = Path::new("wal");
    let map = |error, operation| map_error(path, error, operation, 7, 0);
    assert!(matches!(
        map(fanwal::Error::Trimmed { first: 9 }, Operation::Read),
        WalError::Trimmed {
            offset: 7,
            first: 9
        }
    ));
    assert!(matches!(
        map(fanwal::Error::OutOfRange { head: 5 }, Operation::Read),
        WalError::OffsetOutOfRange {
            offset: 7,
            first: 0,
            last: 4
        }
    ));
    assert!(matches!(
        map(fanwal::Error::Failed, Operation::Write),
        WalError::Failed { .. }
    ));
    assert!(matches!(
        map(fanwal::Error::Closed, Operation::Read),
        WalError::Closed
    ));
    assert!(matches!(
        map(
            fanwal::Error::Corrupt {
                segment: 3,
                position: 12
            },
            Operation::Read
        ),
        WalError::Corrupt {
            segment: 3,
            position: 12,
            ..
        }
    ));
    for (operation, context) in [
        (Operation::Open, "failed to open the wal"),
        (Operation::Read, "failed to read the wal"),
        (Operation::Write, "failed to write the wal"),
    ] {
        let error = map(fanwal::Error::Io(std::io::Error::other("disk")), operation);
        assert!(error.to_string().starts_with(context), "{error}");
    }
    assert!(matches!(
        map(fanwal::Error::NoRuntime, Operation::Open),
        WalError::Open { .. }
    ));
}

#[test]
fn test_wal_fails_its_calls_once_fanwal_closed_under_it() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..3, "A").await;
        wal.log.clone().close().await.unwrap();
        assert!(matches!(wal.truncate(1).await, Err(WalError::Closed)));
        assert!(matches!(
            wal.truncate(INVALID_OFFSET).await,
            Err(WalError::Closed)
        ));
        assert!(matches!(wal.clear().await, Err(WalError::Closed)));
        wal.append_async(&entry(3, "A"), None).await.unwrap();
        assert!(matches!(wal.truncate(1).await, Err(WalError::Closed)));
        wal.append_async(&entry(4, "A"), None).await.unwrap();
        assert!(matches!(wal.clear().await, Err(WalError::Closed)));
        wal.append_async(&entry(5, "A"), None).await.unwrap();
        assert!(matches!(wal.sync().await, Err(WalError::Closed)));
        assert!(matches!(
            wal.append(&entry(6, "A")).await,
            Err(WalError::Closed)
        ));
        let mut buf = Vec::new();
        assert!(matches!(wal.read(0, &mut buf).await, Err(WalError::Closed)));
        assert!(!wal.is_failed());
        assert!(matches!(wal.close().await, Err(WalError::Closed)));
    });
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        wal.log.clone().close().await.unwrap();
        let error = wal.append_async(&entry(5, "A"), Some(1)).await.unwrap_err();
        assert!(matches!(error, WalError::Closed), "{error}");
        assert!(matches!(wal.close().await, Err(WalError::Closed)));
    });
}
