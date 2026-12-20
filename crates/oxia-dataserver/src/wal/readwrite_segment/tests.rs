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

use std::path::PathBuf;
use std::pin::pin;
use std::task::{Context, Poll};

use buffa::Message;
#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;
use roble::sim::SimFs;

use super::*;
use crate::wal::codec::tests::{GO_LOG_SEGMENT_SIZE, GO_LOGS, go_log_entry};
use crate::wal::codec::{self, Codec};
use crate::wal::segment_config::SCAN_CHUNK;
use crate::wal::segment_config::tests::{
    DIR, Fault, FaultFs, INJECTED, append_entries, capture_logs, copy_go_log, corrupt_payload,
    create_file, entry_position, file_bytes, poke, read_text, simulate,
};
use crate::wal::{INVALID_OFFSET, ReadOnlySegment};

const TXN: &str = "wal/0.txnx";
const IDX: &str = "wal/0.idxx";

#[test]
fn test_read_write_segment() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 128 * 1024, None).await;
        assert_eq!(rw.base_offset(), 0);
        assert_eq!(rw.last_offset(), -1);

        rw.append(0, b"entry-0").unwrap();
        assert_eq!(rw.base_offset(), 0);
        assert_eq!(rw.last_offset(), 0);

        rw.flush().await.unwrap();

        rw.append(1, b"entry-1").unwrap();
        assert_eq!(rw.base_offset(), 0);
        assert_eq!(rw.last_offset(), 1);

        rw.close().await.unwrap();

        // Reopened, it recovers its records
        let rw = open(&fs, 0, 128 * 1024, None).await;
        assert_eq!(rw.base_offset(), 0);
        assert_eq!(rw.last_offset(), 1);
        assert_eq!(read_text(&rw, 0).await, "entry-0");
        assert_eq!(read_text(&rw, 1).await, "entry-1");
        rw.close().await.unwrap();
    });
}

#[test]
fn test_read_write_segment_non_zero() {
    simulate(async |fs| {
        let rw = open(&fs, 5, 128 * 1024, None).await;
        assert_eq!(rw.base_offset(), 5);
        assert_eq!(rw.last_offset(), 4);

        rw.append(5, b"entry-0").unwrap();
        assert_eq!(rw.last_offset(), 5);
        rw.flush().await.unwrap();
        rw.append(6, b"entry-1").unwrap();
        assert_eq!(rw.last_offset(), 6);

        for offset in [4, 8] {
            let err = rw.append(offset, b"entry").unwrap_err();
            assert!(
                matches!(err, WalError::InvalidNextOffset { expected: 7, .. }),
                "{err}"
            );
            assert_eq!(rw.base_offset(), 5);
            assert_eq!(rw.last_offset(), 6);
        }
        rw.close().await.unwrap();

        let rw = open(&fs, 5, 128 * 1024, None).await;
        assert_eq!(rw.base_offset(), 5);
        assert_eq!(rw.last_offset(), 6);
        assert_eq!(read_text(&rw, 6).await, "entry-1");
    });
}

#[test]
fn test_read_write_segment_has_space() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024, None).await;
        let header_size = Codec::V2.header_size() as usize;

        assert!(rw.has_space(10));
        assert!(!rw.has_space(1024));
        assert!(rw.has_space(1024 - header_size));
        assert!(!rw.has_space(1021));

        rw.append(0, &[0; 100]).unwrap();
        assert!(rw.has_space(10));
        assert!(!rw.has_space(1020));
        assert!(!rw.has_space(1020 - 100));
        assert!(rw.has_space(1024 - 100 - header_size * 2));
    });
}

/// A record above the commit offset that a crash left cut short, or with
/// another CRC, was never acknowledged: the reopen discards it, and the entry
/// is appended again. At or below the commit offset, the reopen fails. From
/// the four `TestReadWriteSegment_Broken*` tests: a length past the end of the
/// segment, and a previous CRC that doesn't chain.
#[test]
fn test_read_write_segment_broken_data() {
    for (field, expected) in [(0, "Overflow"), (4, "Corrupted")] {
        for commit_offset in [1, 2] {
            simulate(async |fs| {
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
            });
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
        simulate(async |fs| {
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
        });
    }
}

/// The reopen logs the corrupted record that it discards, uncommitted, and
/// the zeroing of the data past the last entry it recovers, as the Go segment
/// does. Not in the Go tests.
#[test]
fn test_read_write_segment_open_logs_discarded_data() {
    let position = entry_position(Codec::V2, 0, 3);
    let logs = capture_logs(|| {
        simulate(async |fs| {
            let rw = open(&fs, 0, 1024, Some(2)).await;
            append_entries(&rw, 0..6);
            rw.close().await.unwrap();
            corrupt_payload(&fs, Path::new(TXN), Codec::V2, position).await;

            open(&fs, 0, 1024, Some(2)).await.close().await.unwrap();
        });
    });
    let prefix = "WARN oxia_dataserver::wal::readwrite_segment:";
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
    simulate(async |fs| {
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
    });
}

/// The zeroes of a discarded tail reach every chunk of the segment that holds
/// something, and leave the others alone. Not in the Go tests, which map the
/// segment.
#[test]
fn test_read_write_segment_zeroes_discarded_tail_across_chunks() {
    simulate(async |fs| {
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
    });
}

#[test]
fn test_segment_append_should_not_panic() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024, None).await;
        append_entries(&rw, 0..51);
        let err = rw.append(51, b"entry-51").unwrap_err();
        assert!(matches!(err, WalError::SegmentFull { size: 8 }), "{err}");
    });
}

/// Appends and reads go on while a flush waits on the disk, and the reads see
/// what the flush is writing, and what it isn't: the flusher must not block
/// the appends or the tailing reads for the duration of the sync. From
/// `TestReadWriteSegment_ConcurrentAppendReadFlush`, with the disk waits of a
/// simulation rather than goroutines.
#[test]
fn test_read_write_segment_concurrent_append_read_flush() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 10 * 1024 * 1024, None).await;
        rw.append(0, b"entry-0").unwrap();
        let mut next = 1;
        for _ in 0..50 {
            let flush = rw.flush();
            let (flushed, waits) = run_with_disk_waits(&fs, flush, async |_| {
                for _ in 0..3 {
                    rw.append(next, format!("entry-{next}").as_bytes()).unwrap();
                    next += 1;
                }
                let last = rw.last_offset();
                assert_eq!(read_text(&rw, last).await, format!("entry-{last}"));
                assert_eq!(
                    read_text(&rw, last / 2).await,
                    format!("entry-{}", last / 2)
                );
            })
            .await;
            flushed.unwrap();
            // The write and the sync
            assert!(waits >= 1);
        }
        for i in 0..next {
            assert_eq!(read_text(&rw, i).await, format!("entry-{i}"));
        }
        rw.close().await.unwrap();

        let rw = open(&fs, 0, 10 * 1024 * 1024, None).await;
        assert_eq!(rw.last_offset(), next - 1);
    });
}

/// A flush that starts while one runs waits for it, then writes what was
/// appended since. Not in the Go tests, whose msyncs run side by side.
#[test]
fn test_read_write_segment_flush_waits_for_running_flush() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024, None).await;
        rw.sync_file_if_needed().await.unwrap();
        rw.append(0, b"entry-0").unwrap();
        let mut second = None;
        let (first, _) = run_with_disk_waits(&fs, rw.flush(), async |wait| {
            if wait == 1 {
                rw.append(1, b"entry-1").unwrap();
                let mut flush = Box::pin(rw.flush());
                assert!(poll_now(flush.as_mut()).is_pending());
                second = Some(flush);
            }
        })
        .await;
        first.unwrap();
        // The first flush wrote entry 0 only
        let durable = fs.durable(Path::new(TXN)).unwrap();
        assert_eq!(&durable[..19], &file_record(0)[..]);
        assert!(durable[19..].iter().all(|&b| b == 0));

        // The second writes entry 1 after it
        second.unwrap().await.unwrap();
        fs.crash();
        let rw = open(&fs, 0, 1024, None).await;
        assert_eq!(rw.last_offset(), 1);
        assert_eq!(read_text(&rw, 1).await, "entry-1");
    });
}

/// What a flush synced survives a crash, and what was appended after it
/// doesn't. A new segment's file survives a crash once
/// `sync_file_if_needed` has synced it, and its directory (D22). Not in the
/// Go tests.
#[test]
fn test_read_write_segment_flush_is_durable() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024, None).await;
        fs.crash();
        assert_eq!(fs.durable(Path::new(TXN)), None);

        let rw2 = open(&fs, 0, 1024, None).await;
        drop(rw);
        rw2.sync_file_if_needed().await.unwrap();
        // Once
        let ops = fs.ops();
        rw2.sync_file_if_needed().await.unwrap();
        assert_eq!(fs.ops(), ops);

        append_entries(&rw2, 0..3);
        rw2.flush().await.unwrap();
        append_entries(&rw2, 3..5);
        fs.crash();
        drop(rw2);

        let rw = open(&fs, 0, 1024, None).await;
        assert_eq!(rw.last_offset(), 2);
        assert_eq!(read_text(&rw, 2).await, "entry-2");
        let ops = fs.ops();
        rw.sync_file_if_needed().await.unwrap();
        assert_eq!(fs.ops(), ops + 2);
        rw.sync_file_if_needed().await.unwrap();
        assert_eq!(fs.ops(), ops + 2);
    });
}

/// A flush syncs the file's data, as the Go segment's msync does, and
/// the sync of a new file is a full one, as the Go segment's fsync. [`SimFs`]
/// doesn't tell the two apart: failing the data syncs alone fails the flush,
/// and not the sync of the new file. Not in the Go tests.
#[test]
fn test_read_write_segment_flush_syncs_data() {
    simulate(async |fs| {
        let fs = FaultFs::new(fs, TXN, Fault::SyncData);
        let rw = ReadWriteSegment::open(fs, Path::new(DIR), 0, 1024, 0, None)
            .await
            .unwrap();
        rw.sync_file_if_needed().await.unwrap();
        rw.append(0, b"entry-0").unwrap();

        let err = rw.flush().await.unwrap_err();
        assert!(
            matches!(
                err,
                WalError::Io {
                    context: "failed to sync segment file",
                    ..
                }
            ),
            "{err}"
        );
        assert!(err.to_string().contains(INJECTED), "{err}");
    });
}

/// A flush with nothing new to write or sync does nothing. Not in the Go
/// tests, whose flush always syncs the mapping.
#[test]
fn test_read_write_segment_flush_without_new_records() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024, None).await;
        let ops = fs.ops();
        rw.flush().await.unwrap();
        assert_eq!(fs.ops(), ops);
        append_entries(&rw, 0..1);
        rw.flush().await.unwrap();
        // The write, then the sync
        assert_eq!(fs.ops(), ops + 2);
        rw.flush().await.unwrap();
        assert_eq!(fs.ops(), ops + 2);
    });
}

/// A flush whose write or sync fails leaves its records to the next one, which
/// writes them again before it syncs. Not in the Go tests.
#[test]
fn test_read_write_segment_flush_failure_is_retried() {
    for n in [1, 2] {
        simulate(async |fs| {
            let rw = open(&fs, 0, 1024, None).await;
            rw.sync_file_if_needed().await.unwrap();
            append_entries(&rw, 0..3);
            fs.fail_at(n);
            let err = rw.flush().await.unwrap_err();
            fs.stop_failing();
            let expected = [
                "failed to write segment file",
                "failed to sync segment file",
            ];
            assert!(
                err.to_string().starts_with(expected[n as usize - 1]),
                "{err}"
            );
            assert_eq!(read_text(&rw, 2).await, "entry-2");

            let ops = fs.ops();
            rw.flush().await.unwrap();
            assert_eq!(fs.ops(), ops + 2);
            fs.crash();
            let rw = open(&fs, 0, 1024, None).await;
            assert_eq!(rw.last_offset(), 2);
        });
    }
}

#[test]
fn test_read_write_segment_write_leaves_sync_to_flush() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024, None).await;
        rw.sync_file_if_needed().await.unwrap();
        append_entries(&rw, 0..3);
        let ops = fs.ops();
        rw.write().await.unwrap();
        assert_eq!(fs.ops(), ops + 1);
        rw.write().await.unwrap();
        assert_eq!(fs.ops(), ops + 1);
        assert_eq!(read_text(&rw, 2).await, "entry-2");

        let ops = fs.ops();
        rw.flush().await.unwrap();
        assert_eq!(fs.ops(), ops + 1);
        fs.crash();
        let rw = open(&fs, 0, 1024, None).await;
        assert_eq!(rw.last_offset(), 2);
    });
}

#[test]
fn test_read_write_segment_write_is_lost_without_flush() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024, None).await;
        rw.sync_file_if_needed().await.unwrap();
        append_entries(&rw, 0..3);
        rw.write().await.unwrap();
        fs.crash();
        let rw = open(&fs, 0, 1024, None).await;
        assert_eq!(rw.last_offset(), -1);
    });
}

#[test]
fn test_read_write_segment_write_failure_is_retried() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024, None).await;
        rw.sync_file_if_needed().await.unwrap();
        append_entries(&rw, 0..3);
        fs.fail_at(1);
        let err = rw.write().await.unwrap_err();
        fs.stop_failing();
        assert!(
            err.to_string().starts_with("failed to write segment file"),
            "{err}"
        );

        let ops = fs.ops();
        rw.write().await.unwrap();
        assert_eq!(fs.ops(), ops + 1);
        rw.flush().await.unwrap();
        fs.crash();
        let rw = open(&fs, 0, 1024, None).await;
        assert_eq!(rw.last_offset(), 2);
    });
}

/// Reopening a segment for writes removes the index file left by its previous
/// incarnation: the index goes stale with the first new append, and a crash
/// before the close that rewrites it would leave it next to newer records.
#[test]
fn test_read_write_segment_reopen_removes_stale_index() {
    simulate(async |fs| {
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
    });
}

/// Truncating moves the last CRC back to the record of the truncation point:
/// the next append chains from it, not from a truncated record. The V1 codec
/// has no CRC, and keeps reporting zero.
#[test]
fn test_read_write_segment_truncate_resets_last_crc() {
    for codec in [Codec::V2, Codec::V1] {
        for flushed in [false, true] {
            simulate(async |fs| {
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
            });
        }
    }
}

/// A truncation to a record of the tail, after a flush, keeps what the file
/// has, and drops the rest of the tail. Not in the Go tests.
#[test]
fn test_read_write_segment_truncate_within_tail() {
    simulate(async |fs| {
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
    });
}

/// A truncation zeroes the records that a flush wrote, but didn't sync. Not
/// in the Go tests.
#[test]
fn test_read_write_segment_truncate_zeroes_unsynced_records() {
    simulate(async |fs| {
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
    });
}

/// A truncation whose zeroing, or its sync, fails drops the entries all the
/// same, and the next flush zeroes their records again.
#[test]
fn test_read_write_segment_truncate_zeroes_again_after_failure() {
    for (n, expected) in [
        (2, "failed to zero segment file"),
        (3, "failed to sync segment file"),
    ] {
        simulate(async |fs| {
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
            fs.crash();
            let bytes = fs.durable(Path::new(TXN)).unwrap();
            let end = entry_position(Codec::V2, 0, 1) as usize;
            assert!(bytes[end..].iter().all(|&b| b == 0));
        });
    }
}

/// A close after a failed truncation zeroes the dropped records, as Go's
/// zeroes reach its mapping, so they don't come back on the next open.
#[test]
fn test_read_write_segment_close_zeroes_after_failed_truncate() {
    for n in [2, 3] {
        simulate(async |fs| {
            let rw = open(&fs, 0, 1024, None).await;
            rw.sync_file_if_needed().await.unwrap();
            append_entries(&rw, 0..3);
            rw.flush().await.unwrap();
            fs.fail_at(n);
            rw.truncate(0).await.unwrap_err();
            fs.stop_failing();
            rw.close().await.unwrap();

            let rw = open(&fs, 0, 1024, None).await;
            assert_eq!(rw.last_offset(), 0);
        });
    }
}

/// A read from the file goes on while appends do. From
/// `TestReadWriteSegmentReadConcurrentWithAppendAndClose`, without the close,
/// which takes the segment, and can't run beside a read.
#[test]
fn test_read_write_segment_read_concurrent_with_append() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024, None).await;
        rw.append(0, b"entry-0").unwrap();
        rw.flush().await.unwrap();
        let mut buf = Vec::new();
        let (read, waits) = run_with_disk_waits(&fs, rw.read(0, &mut buf), async |_| {
            rw.append(1, b"entry-1").unwrap();
        })
        .await;
        assert_eq!(waits, 1);
        assert_eq!(read.unwrap().payload, b"entry-0");
        assert_eq!(read_text(&rw, 1).await, "entry-1");
    });
}

/// The open fails, and leaves nothing open, when an operation of the
/// filesystem fails, whichever it is, and opens once it works again. From
/// the `TestReadWriteSegmentNewFails*` tests of the directory, the creation
/// of the file, and its extension to the segment size, which the simulated
/// filesystem fails rather than its permissions.
#[test]
fn test_read_write_segment_open_fails_on_filesystem_errors() {
    simulate(async |fs| {
        let mut contexts = Vec::new();
        for n in 1.. {
            let ops = fs.ops();
            fs.fail_at(n);
            let opened = ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, 1024, 0, None).await;
            fs.stop_failing();
            let failed = fs.ops() - ops >= n;
            match opened {
                Ok(rw) => {
                    assert!(!failed);
                    rw.close().await.unwrap();
                    break;
                }
                Err(WalError::Io { context, .. }) => contexts.push(context),
                Err(err) => panic!("{err}"),
            }
        }
        for context in [
            "failed to create wal directory",
            "failed to look for segment file",
            "failed to open segment file",
            "failed to extend segment file",
            "failed to read segment file",
        ] {
            assert!(contexts.contains(&context), "{context}: {contexts:?}");
        }

        // A segment that is there
        let rw = open(&fs, 0, 1024, None).await;
        append_entries(&rw, 0..3);
        rw.close().await.unwrap();
        let mut failures = 0;
        for n in 1.. {
            let ops = fs.ops();
            fs.fail_at(n);
            let opened = ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, 1024, 0, None).await;
            fs.stop_failing();
            if fs.ops() - ops < n {
                opened.unwrap().close().await.unwrap();
                break;
            }
            let err = opened.unwrap_err();
            assert!(matches!(err, WalError::Io { .. }), "{err}");
            failures += 1;
        }
        assert!(failures >= 4, "{failures}");
        let rw = open(&fs, 0, 1024, None).await;
        assert_eq!(rw.last_offset(), 2);
    });
}

/// A failure to read the length of the segment's file, which [`SimFs`]
/// doesn't fail.
#[test]
fn test_read_write_segment_open_fails_when_segment_file_cannot_be_statted() {
    simulate(async |fs| {
        let fs = FaultFs::new(fs, TXN, Fault::Len);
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
    });
}

#[test]
fn test_read_write_segment_read_reports_corrupted_record() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024, None).await;
        rw.append(0, b"entry-0").unwrap();
        rw.flush().await.unwrap();
        corrupt_payload(&fs, Path::new(TXN), Codec::V2, 0).await;

        let mut buf = Vec::new();
        let err = rw.read(0, &mut buf).await.unwrap_err();
        assert!(
            matches!(
                err,
                WalError::Record {
                    offset: 0,
                    error: codec::CodecError::Corrupted { .. },
                    ..
                }
            ),
            "{err}"
        );
        assert!(err.to_string().contains("entryOffset: 0"), "{err}");
    });
}

#[test]
fn test_read_write_segment_read_reports_empty_record() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024, None).await;
        rw.append(0, b"entry-0").unwrap();
        rw.flush().await.unwrap();
        poke(&fs, Path::new(TXN), 0, &[0; 4]).await;

        let mut buf = Vec::new();
        let err = rw.read(0, &mut buf).await.unwrap_err();
        assert!(
            matches!(
                err,
                WalError::Record {
                    error: codec::CodecError::EmptyPayload,
                    ..
                }
            ),
            "{err}"
        );
    });
}

/// A read of an entry that the segment doesn't hold fails.
#[test]
fn test_read_write_segment_read_rejects_offset_outside_segment() {
    simulate(async |fs| {
        let rw = open(&fs, 10, 1024, None).await;
        rw.append(10, b"entry-10").unwrap();
        let mut buf = Vec::new();
        for offset in [9, 11] {
            let err = rw.read(offset, &mut buf).await.unwrap_err();
            assert!(
                matches!(
                    err,
                    WalError::OffsetOutOfRange {
                        first: 10,
                        last: 10,
                        ..
                    }
                ),
                "{err}"
            );
        }
    });
}

/// A read from the file fails when the file can't be read.
#[test]
fn test_read_write_segment_read_fails_when_file_cannot_be_read() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024, None).await;
        rw.append(0, b"entry-0").unwrap();
        rw.flush().await.unwrap();
        fs.fail_at(1);
        let mut buf = Vec::new();
        let err = rw.read(0, &mut buf).await.unwrap_err();
        assert!(
            err.to_string().starts_with("failed to read segment file"),
            "{err}"
        );
    });
}

#[test]
fn test_read_write_segment_append_rejects_empty_payload() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024, None).await;
        let err = rw.append(0, b"").unwrap_err();
        assert!(matches!(err, WalError::EmptyPayload), "{err}");
        assert_eq!(rw.last_offset(), INVALID_OFFSET);
    });
}

/// A sync of a new file that fails is done again by the next call: the sync
/// of the file, or of its directory.
#[test]
fn test_read_write_segment_sync_file_if_needed_reports_sync_failure() {
    for n in [1, 2] {
        simulate(async |fs| {
            let rw = open(&fs, 0, 1024, None).await;
            fs.fail_at(n);
            rw.sync_file_if_needed().await.unwrap_err();
            fs.stop_failing();
            let ops = fs.ops();
            rw.sync_file_if_needed().await.unwrap();
            assert_eq!(fs.ops(), ops + 2);
            fs.crash();
            assert_eq!(fs.durable(Path::new(TXN)).map(|b| b.len()), Some(1025));
        });
    }
}

/// The close fails when its write of the tail, or of the index file, does.
#[test]
fn test_read_write_segment_close_reports_index_write_failure() {
    for codec in Codec::SUPPORTED {
        for n in 1..=3 {
            simulate(async |fs| {
                let txn = PathBuf::from(format!("wal/0{}", codec.txn_extension()));
                create_file(&fs, &txn, &[0; 1024]).await;
                let rw = open(&fs, 0, 1024, None).await;
                rw.append(0, b"entry-0").unwrap();
                // The write of the tail, the creation of the index file, and
                // its write
                fs.fail_at(n);
                let err = rw.close().await.unwrap_err();
                assert!(matches!(err, WalError::Io { .. }), "{codec:?}: {err}");
            });
        }
    }
}

#[test]
fn test_read_write_segment_truncate_rejects_offset_outside_segment() {
    simulate(async |fs| {
        let rw = open(&fs, 10, 1024, None).await;
        rw.append(10, b"entry-10").unwrap();
        for offset in [9, 11] {
            let err = rw.truncate(offset).await.unwrap_err();
            assert!(matches!(err, WalError::OffsetOutOfRange { .. }), "{err}");
        }
        assert_eq!(rw.last_offset(), 10);
    });
}

#[test]
fn test_read_write_segment_truncate_fails_on_corrupted_record() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024, None).await;
        append_entries(&rw, 0..2);
        rw.flush().await.unwrap();
        corrupt_payload(&fs, Path::new(TXN), Codec::V2, 0).await;

        let err = rw.truncate(0).await.unwrap_err();
        assert!(
            matches!(
                err,
                WalError::Record {
                    error: codec::CodecError::Corrupted { .. },
                    ..
                }
            ),
            "{err}"
        );
        assert_eq!(rw.last_offset(), 1);
    });
}

/// Deleting a segment removes its files. Not in the Go tests.
#[test]
fn test_read_write_segment_delete() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024, None).await;
        append_entries(&rw, 0..2);
        rw.delete().await.unwrap();
        assert!(fs.list(Path::new(DIR)).await.unwrap().is_empty());
        fs.crash();
        assert!(fs.list(Path::new(DIR)).await.unwrap().is_empty());
    });
}

/// The segments that the Rust log writes are the ones that the Go log writes,
/// byte for byte, index files too, for the same entries, rolling over to a
/// new segment when the next entry doesn't fit, with the chain of CRCs across
/// segments. The logs of `TestWalGolden`, in the latest format. Not in the Go
/// tests.
#[test]
fn test_read_write_segment_writes_go_segments() {
    simulate(async |fs| {
        let (formats, entries) = GO_LOGS[0];
        assert!(formats.iter().all(|&codec| codec == Codec::LATEST));
        let go = Path::new("go");
        copy_go_log(&fs, 0, go).await;
        let segment_size = GO_LOG_SEGMENT_SIZE as u32;

        let mut base = 0;
        let mut rw = open(&fs, base, segment_size, None).await;
        for offset in 0..entries {
            let payload = go_log_entry(offset).encode_to_vec();
            if !rw.has_space(payload.len()) {
                let last_crc = rw.last_crc();
                rw.close().await.unwrap();
                base = offset;
                rw = ReadWriteSegment::open(
                    fs.clone(),
                    Path::new(DIR),
                    base,
                    segment_size,
                    last_crc,
                    None,
                )
                .await
                .unwrap();
            }
            rw.append(offset, &payload).unwrap();
        }
        rw.close().await.unwrap();

        let names: Vec<_> = fs
            .list(go)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        let written: Vec<_> = fs
            .list(Path::new(DIR))
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert_eq!(written, names);
        for name in names {
            assert_eq!(
                file_bytes(&fs, &Path::new(DIR).join(&name)).await,
                file_bytes(&fs, &go.join(&name)).await,
                "{}",
                name.display()
            );
        }
    });
}

/// Once warm, an append, a read from the tail and a read from the file
/// allocate nothing (D39). The Go segment allocates nothing either: it copies
/// into its mapping.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_read_write_segment_does_not_allocate() {
    simulate(async |fs| {
        let rw = open(&fs, 0, 1024 * 1024, None).await;
        let payload = [7; 100];
        // Warm: the index and the tail grow to their size, as the log's
        // first entries grow them
        for offset in 0..200 {
            rw.append(offset, &payload).unwrap();
        }
        rw.flush().await.unwrap();
        for offset in 200..400 {
            rw.append(offset, &payload).unwrap();
        }
        rw.truncate(199).await.unwrap();
        let mut buf = Vec::with_capacity(1024);

        let (n, appended) = allocated_bytes(|| rw.append(200, &payload));
        assert_eq!(n, 0);
        appended.unwrap();
        let (n, read) = allocated_bytes(|| poll_now(rw.read(200, &mut buf)));
        assert_eq!(n, 0);
        assert!(matches!(read, Poll::Ready(Ok(_))));
        let (n, read) = allocated_bytes(|| poll_now(rw.read(100, &mut buf)));
        assert_eq!(n, 0);
        let Poll::Ready(Ok(record)) = read else {
            panic!("the read didn't finish");
        };
        assert_eq!(record.payload, payload);
    });
}

/// Opens the segment of `base_offset` in [`DIR`].
async fn open(
    fs: &SimFs,
    base_offset: i64,
    segment_size: u32,
    commit_offset: Option<i64>,
) -> ReadWriteSegment<SimFs> {
    ReadWriteSegment::open(
        fs.clone(),
        Path::new(DIR),
        base_offset,
        segment_size,
        0,
        commit_offset,
    )
    .await
    .unwrap()
}

/// The V2 record of entry `entry-<i>`, chained after none: the first record
/// of a log.
fn file_record(i: i64) -> Vec<u8> {
    let mut record = Vec::new();
    Codec::V2.append_record(&mut record, 0, format!("entry-{i}").as_bytes());
    record
}

/// Runs `future`, polling it again each time that it waits on the disk, and
/// runs `wait` while it waits, with the number of the wait, from 1. Returns
/// its output, and how many times it waited.
async fn run_with_disk_waits<T>(
    fs: &SimFs,
    future: impl Future<Output = T>,
    mut wait: impl AsyncFnMut(usize),
) -> (T, usize) {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    let mut waits = 0;
    fs.pause_at(1);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return (output, waits);
        }
        waits += 1;
        wait(waits).await;
        // The operation that it waits on runs when it is polled again: the
        // next one waits
        fs.pause_at(2);
    }
}

fn poll_now<F: Future>(future: F) -> Poll<F::Output> {
    pin!(future).poll(&mut Context::from_waker(Waker::noop()))
}
