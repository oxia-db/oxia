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

use roble::{Access, Fs};

use oxia_rt::Runtime;
use roble::sim::SimFs;

use crate::ReadOnlySegment;
use crate::WalError;
use crate::codec::Codec;
use crate::readwrite_segment::ReadWriteSegment;
use crate::readwrite_segment::tests::fixtures::{IDX, TXN, open};
use crate::segment_config::SCAN_CHUNK;
use crate::segment_config::tests::{
    DIR, Fault, FaultFs, INJECTED, append_entries, capture_logs, corrupt_payload, create_file,
    entry_position, file_bytes, poke, read_text,
};

/// A record above the commit offset that a crash left cut short, or with
/// another CRC, was never acknowledged: the reopen discards it, and the entry
/// is appended again. At or below the commit offset, the reopen fails. From
/// the four `TestReadWriteSegment_Broken*` tests: a length past the end of the
/// segment, and a previous CRC that doesn't chain.
#[test]
fn test_read_write_segment_broken_data() {
    for (field, expected) in [(0, "Overflow"), (4, "Corrupted")] {
        for commit_offset in [1, 2] {
            Runtime::block_on_compio(|_| async move {
                let fs = SimFs::new();
                let context = format!("field at {field}, commit offset {commit_offset}");
                let rw = open(&fs, 0, 1024, Some(commit_offset)).await;
                for i in 0..3 {
                    rw.append(i, format!("entry-{i}").as_bytes()).unwrap();
                    assert_eq!(read_text(&rw, i).await, format!("entry-{i}"));
                }
                rw.close().await.unwrap();
                let position = entry_position(Codec::V2, 0, 2) + field;
                poke(&fs, Path::new(TXN), position, &9_999_999u32.to_be_bytes()).await;

                let reopened = ReadWriteSegment::open(
                    fs.clone(),
                    Path::new(DIR),
                    0,
                    1024,
                    0,
                    Some(commit_offset),
                )
                .await;
                if commit_offset == 2 {
                    let err = reopened.unwrap_err();
                    let WalError::Recovery { error, .. } = &err else {
                        panic!("{context}: {err}");
                    };
                    assert_eq!(error.entry_offset, 2, "{context}");
                    assert!(
                        format!("{:?}", error.error).starts_with(expected),
                        "{context}"
                    );
                    return;
                }
                let rw = reopened.unwrap();
                assert_eq!(rw.last_offset(), 1, "{context}");
                rw.append(2, b"entry-2").unwrap();
                assert_eq!(read_text(&rw, 2).await, "entry-2", "{context}");
                rw.close().await.unwrap();
            })
            .expect("compio starts");
        }
    }
}

/// The recovery discards a corrupted record past the commit offset along with
/// everything after it: the discarded records must not come back when new
/// appends end right where one of them starts, as a new entry of the same size
/// replacing the corrupted one does. The V1 codec has no CRC: it only rejects
/// a record that runs past the segment, which it takes for the end of the
/// records.
#[test]
fn test_read_write_segment_discarded_data_not_resurrected() {
    for (name, codec, corrupt_size) in [
        ("corrupted payload", Codec::V2, false),
        ("corrupted size", Codec::V2, true),
        ("v1 corrupted size", Codec::V1, true),
    ] {
        Runtime::block_on_compio(|_| async move {
            let fs = SimFs::new();
            let txn = PathBuf::from(format!("wal/0{}", codec.txn_extension()));
            if codec == Codec::V1 {
                // A file with the V1 extension selects the V1 codec
                create_file(&fs, &txn, &[0; 1024]).await;
            }
            let rw = open(&fs, 0, 1024, Some(2)).await;
            for i in 0..=5 {
                rw.append(i, format!("old-entry-{i}").as_bytes()).unwrap();
            }
            rw.close().await.unwrap();

            // A torn write of the uncommitted entry 3, followed by whole entries
            let position: u32 = (0..3)
                .map(|i| codec.header_size() + format!("old-entry-{i}").len() as u32)
                .sum();
            if corrupt_size {
                poke(&fs, &txn, position, &9_999_999u32.to_be_bytes()).await;
            } else {
                corrupt_payload(&fs, &txn, codec, position).await;
            }

            let rw = open(&fs, 0, 1024, Some(2)).await;
            assert_eq!(rw.last_offset(), 2, "{name}");
            let bytes = file_bytes(&fs, &txn).await;
            assert!(bytes[position as usize..].iter().all(|&b| b == 0), "{name}");
            // And durable
            assert_eq!(fs.durable(&txn).unwrap(), bytes, "{name}");

            rw.append(3, b"new-entry-3").unwrap();
            rw.close().await.unwrap();

            let rw = open(&fs, 0, 1024, Some(2)).await;
            assert_eq!(rw.last_offset(), 3, "{name}");
            assert_eq!(read_text(&rw, 3).await, "new-entry-3", "{name}");
            rw.close().await.unwrap();
        })
        .expect("compio starts");
    }
}

/// The reopen logs the corrupted record that it discards, uncommitted, and
/// the zeroing of the data past the last entry it recovers, as the Go segment
/// does. Not in the Go tests.
#[test]
fn test_read_write_segment_open_logs_discarded_data() {
    let position = entry_position(Codec::V2, 0, 3);
    let logs = capture_logs(|| {
        Runtime::block_on_compio(|_| async move {
            let fs = SimFs::new();
            let rw = open(&fs, 0, 1024, Some(2)).await;
            append_entries(&rw, 0..6);
            rw.close().await.unwrap();
            corrupt_payload(&fs, Path::new(TXN), Codec::V2, position).await;

            open(&fs, 0, 1024, Some(2)).await.close().await.unwrap();
        })
        .expect("compio starts");
    });
    let prefix = "WARN oxia_wal::readwrite_segment::recovery:";
    assert_eq!(logs.len(), 2, "{logs:?}");
    assert!(
        logs[0].starts_with(&format!(
            "{prefix} discard the corrupted uncommitted data. entry_id=3 error=data corrupted: "
        )),
        "{logs:?}"
    );
    assert_eq!(
        logs[1],
        format!(
            "{prefix} Zeroing the discarded data past the last recovered entry of the wal \
             segment. path={TXN} last_entry_offset=2 file_offset={position}"
        )
    );
}

/// The reopen fails when the zeroes of a discarded tail can't be written or
/// synced, and zeroes it at the next one. From
/// `TestReadWriteSegmentNewFailsWhenDiscardedTailCannotBeZeroed`, which fails
/// the sync only.
#[test]
fn test_read_write_segment_open_fails_when_discarded_tail_cannot_be_zeroed() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        let rw = open(&fs, 0, 1024, Some(1)).await;
        append_entries(&rw, 0..4);
        rw.close().await.unwrap();
        // A torn write of the uncommitted entry 2, followed by the whole entry 3
        corrupt_payload(
            &fs,
            Path::new(TXN),
            Codec::V2,
            entry_position(Codec::V2, 0, 2),
        )
        .await;
        let corrupted = file_bytes(&fs, Path::new(TXN)).await;

        let mut contexts = Vec::new();
        for n in 1.. {
            poke(&fs, Path::new(TXN), 0, &corrupted).await;
            let ops = fs.ops();
            fs.fail_at(n);
            let opened =
                ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, 1024, 0, Some(1)).await;
            fs.stop_failing();
            if fs.ops() - ops < n {
                opened.unwrap().close().await.unwrap();
                break;
            }
            match opened.unwrap_err() {
                WalError::Io { context, .. } => contexts.push(context),
                err => panic!("{err}"),
            }
        }
        for context in [
            "failed to zero the discarded tail of segment file",
            "failed to sync segment file",
        ] {
            assert!(contexts.contains(&context), "{context}: {contexts:?}");
        }
        let rw = open(&fs, 0, 1024, Some(1)).await;
        assert_eq!(rw.last_offset(), 1);
        let bytes = file_bytes(&fs, Path::new(TXN)).await;
        let end = entry_position(Codec::V2, 0, 2) as usize;
        assert!(bytes[end..].iter().all(|&b| b == 0));
    })
    .expect("compio starts");
}

/// The zeroes of a discarded tail reach every chunk of the segment that holds
/// something, and leave the others alone. Not in the Go tests, which map the
/// segment.
#[test]
fn test_read_write_segment_zeroes_discarded_tail_across_chunks() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        let size = 3 * SCAN_CHUNK as u32;
        let rw = open(&fs, 0, size, Some(0)).await;
        append_entries(&rw, 0..3);
        rw.close().await.unwrap();
        corrupt_payload(
            &fs,
            Path::new(TXN),
            Codec::V2,
            entry_position(Codec::V2, 0, 1),
        )
        .await;
        let far = 2 * SCAN_CHUNK as u32 + 100;
        poke(&fs, Path::new(TXN), far, b"stale").await;

        let rw = open(&fs, 0, size, Some(0)).await;
        assert_eq!(rw.last_offset(), 0);
        let bytes = file_bytes(&fs, Path::new(TXN)).await;
        let end = entry_position(Codec::V2, 0, 1) as usize;
        assert!(bytes[end..].iter().all(|&b| b == 0));
    })
    .expect("compio starts");
}

/// Reopening a segment for writes removes the index file left by its previous
/// incarnation: the index goes stale with the first new append, and a crash
/// before the close that rewrites it would leave it next to newer records.
#[test]
fn test_read_write_segment_reopen_removes_stale_index() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        let rw = open(&fs, 0, 128 * 1024, None).await;
        rw.append(0, b"entry-0").unwrap();
        rw.close().await.unwrap();
        assert!(!file_bytes(&fs, Path::new(IDX)).await.is_empty());

        let rw = open(&fs, 0, 128 * 1024, None).await;
        assert!(fs.open(Path::new(IDX), Access::ReadOnly).await.is_err());
        rw.append(1, b"entry-1").unwrap();
        rw.close().await.unwrap();

        // The close wrote an index of the records
        let ro = ReadOnlySegment::open(fs.clone(), Path::new(DIR), 0)
            .await
            .unwrap();
        assert_eq!(ro.last_offset(), 1);
        ro.close().await.unwrap();
    })
    .expect("compio starts");
}

/// A failure to read the length of the segment's file, which [`SimFs`]
/// doesn't fail.
#[test]
fn test_read_write_segment_open_fails_when_segment_file_cannot_be_statted() {
    Runtime::block_on_compio(|_| async move {
        let fs = FaultFs::new(SimFs::new(), TXN, Fault::Len);
        let err = ReadWriteSegment::open(fs, Path::new(DIR), 0, 1024, 0, None)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                WalError::Io {
                    context: "failed to stat segment file",
                    ..
                }
            ),
            "{err}"
        );
        assert!(err.to_string().contains(INJECTED), "{err}");
    })
    .expect("compio starts");
}
