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

use std::path::{Path, PathBuf};

use oxia_rt::Runtime;
use roble::sim::SimFs;

use crate::WalError;
use crate::codec::Codec;
use crate::error::CodecError;
use crate::readwrite_segment::tests::fixtures::{TXN, open};
use crate::segment_config::tests::{
    Crash, append_entries, corrupt_payload, crash, create_file, entry_position, file_bytes,
    read_text,
};

/// Truncating moves the last CRC back to the record of the truncation point:
/// the next append chains from it, not from a truncated record. The V1 codec
/// has no CRC, and keeps reporting zero.
#[test]
fn test_read_write_segment_truncate_resets_last_crc() {
    for codec in [Codec::V2, Codec::V1] {
        for flushed in [false, true] {
            Runtime::block_on_compio(|_| async move {
                let fs = SimFs::new();
                let context = format!("{codec:?}, flushed {flushed}");
                let txn = PathBuf::from(format!("wal/0{}", codec.txn_extension()));
                if codec == Codec::V1 {
                    create_file(&fs, &txn, &[0; 1024]).await;
                }
                let rw = open(&fs, 0, 1024, None).await;
                append_entries(&rw, 0..6);
                if flushed {
                    rw.flush().await.unwrap();
                }
                let mut buf = Vec::new();
                let crc2 = rw.read(2, &mut buf).await.unwrap().payload_crc;
                assert_eq!(crc2 == 0, codec == Codec::V1, "{context}");

                rw.truncate(2).await.unwrap();
                assert_eq!(rw.last_offset(), 2, "{context}");
                assert_eq!(rw.last_crc(), crc2, "{context}");
                // The truncated records are zeroes in the file
                let end = entry_position(codec, 0, 3) as usize;
                let bytes = file_bytes(&fs, &txn).await;
                assert!(bytes[end..].iter().all(|&b| b == 0), "{context}");

                rw.append(3, b"new-entry-3").unwrap();
                rw.close().await.unwrap();

                let rw = open(&fs, 0, 1024, None).await;
                assert_eq!(rw.last_offset(), 3, "{context}");
                let record = rw.read(3, &mut buf).await.unwrap();
                assert_eq!(record.payload, b"new-entry-3", "{context}");
                assert_eq!(record.previous_crc, crc2, "{context}");
                rw.close().await.unwrap();
            })
            .expect("compio starts");
        }
    }
}

/// A truncation to a record of the tail, after a flush, keeps what the file
/// has, and drops the rest of the tail. Not in the Go tests.
#[test]
fn test_read_write_segment_truncate_within_tail() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        let rw = open(&fs, 0, 1024, None).await;
        append_entries(&rw, 0..3);
        rw.flush().await.unwrap();
        append_entries(&rw, 3..6);
        rw.truncate(4).await.unwrap();
        assert_eq!(rw.last_offset(), 4);
        rw.append(5, b"new-entry-5").unwrap();
        rw.close().await.unwrap();

        let rw = open(&fs, 0, 1024, None).await;
        assert_eq!(rw.last_offset(), 5);
        assert_eq!(read_text(&rw, 4).await, "entry-4");
        assert_eq!(read_text(&rw, 5).await, "new-entry-5");
    })
    .expect("compio starts");
}

/// A truncation zeroes the records that a flush wrote, but didn't sync. Not
/// in the Go tests.
#[test]
fn test_read_write_segment_truncate_zeroes_unsynced_records() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        let rw = open(&fs, 0, 1024, None).await;
        append_entries(&rw, 0..3);
        rw.flush().await.unwrap();
        append_entries(&rw, 3..6);
        // The write, then the sync, which fails
        fs.fail_at(2);
        rw.flush().await.unwrap_err();
        fs.stop_failing();
        rw.truncate(1).await.unwrap();
        let bytes = file_bytes(&fs, Path::new(TXN)).await;
        let end = entry_position(Codec::V2, 0, 2) as usize;
        assert!(bytes[end..].iter().all(|&b| b == 0));
    })
    .expect("compio starts");
}

/// A truncation whose zeroing, or its sync, fails drops the entries all the
/// same, and the next flush zeroes their records again.
#[test]
fn test_read_write_segment_truncate_zeroes_again_after_failure() {
    Runtime::block_on_compio(|_| async move {
        for (n, expected) in [
            (2, "failed to zero segment file"),
            (3, "failed to sync segment file"),
        ] {
            let fs = SimFs::new();
            crash(&fs, Crash::PowerLoss, move |fs, _| async move {
                let rw = open(&fs, 0, 1024, None).await;
                rw.sync_file_if_needed().await.unwrap();
                append_entries(&rw, 0..3);
                rw.flush().await.unwrap();
                fs.fail_at(n);
                let err = rw.truncate(0).await.unwrap_err();
                fs.stop_failing();
                assert!(err.to_string().starts_with(expected), "{err}");
                assert_eq!(rw.last_offset(), 0);

                let ops = fs.ops();
                rw.flush().await.unwrap();
                assert_eq!(fs.ops(), ops + 2);
                rw
            })
            .await;
            let bytes = fs.durable(Path::new(TXN)).unwrap();
            let end = entry_position(Codec::V2, 0, 1) as usize;
            assert!(bytes[end..].iter().all(|&b| b == 0));
        }
    })
    .expect("compio starts");
}

#[test]
fn test_read_write_segment_truncate_rejects_offset_outside_segment() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        let rw = open(&fs, 10, 1024, None).await;
        rw.append(10, b"entry-10").unwrap();
        for offset in [9, 11] {
            let err = rw.truncate(offset).await.unwrap_err();
            assert!(matches!(err, WalError::OffsetOutOfRange { .. }), "{err}");
        }
        assert_eq!(rw.last_offset(), 10);
    })
    .expect("compio starts");
}

#[test]
fn test_read_write_segment_truncate_fails_on_corrupted_record() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        let rw = open(&fs, 0, 1024, None).await;
        append_entries(&rw, 0..2);
        rw.flush().await.unwrap();
        corrupt_payload(&fs, Path::new(TXN), Codec::V2, 0).await;

        let err = rw.truncate(0).await.unwrap_err();
        assert!(
            matches!(
                err,
                WalError::Record {
                    error: CodecError::Corrupted { .. },
                    ..
                }
            ),
            "{err}"
        );
        assert_eq!(rw.last_offset(), 1);
    })
    .expect("compio starts");
}
