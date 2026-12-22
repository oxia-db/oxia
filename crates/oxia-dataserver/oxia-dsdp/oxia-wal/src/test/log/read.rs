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
use std::path::Path;

use super::*;
use crate::tests::{append_entries, entry, open, run, segment_files, temp_dir, value};

#[test]
fn test_wal_read() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..3, "A").await;
        assert_eq!(value(&wal, 1).await, "A-1");
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_read_fails_past_the_durable_entries() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..3, "A").await;
        let mut buf = Vec::new();
        for offset in [-1, 3, 10] {
            let error = wal.read(offset, &mut buf).await.unwrap_err();
            assert!(
                matches!(
                    error,
                    WalError::OffsetOutOfRange {
                        first: 0,
                        last: 2,
                        ..
                    }
                ),
                "{offset}: {error}"
            );
        }
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_read_fails_before_the_first_entry() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        wal.append_async(&entry(10, "A"), None).await.unwrap();
        wal.sync().await.unwrap();
        let mut buf = Vec::new();
        let error = wal.read(5, &mut buf).await.unwrap_err();
        assert!(
            matches!(
                error,
                WalError::Trimmed {
                    offset: 5,
                    first: 10
                }
            ),
            "{error}"
        );
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_read_reports_a_corrupted_record() {
    let dir = temp_dir();
    let payload = "x".repeat(1000);
    run(async |_| {
        let wal = open(dir.path()).await;
        append_entries(&wal, 0..150, &payload).await;
        wal.close().await.unwrap();
    });
    corrupt_record(dir.path(), 5);
    run(async |_| {
        let wal = open(dir.path()).await;
        let mut buf = Vec::new();
        let error = wal.read(5, &mut buf).await.unwrap_err();
        assert!(
            matches!(error, WalError::Corrupt { segment: 0, .. }),
            "{error}"
        );
        assert_eq!(value(&wal, 149).await, format!("{payload}-149"));
        wal.close().await.unwrap();
    });
}

fn corrupt_record(dir: &Path, index: usize) {
    let path = dir.join(&segment_files(dir)[0]);
    let mut segment = fs::read(&path).unwrap();
    let mut at = 0;
    for _ in 0..index {
        let size = u32::from_be_bytes(segment[at..at + 4].try_into().unwrap()) as usize;
        at += 12 + size;
    }
    segment[at + 12] ^= 0xff;
    fs::write(&path, segment).unwrap();
}
