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
use roble::sim::SimFs;

use oxia_rt::Runtime;

use super::*;
use crate::ReadWriteSegment;
use crate::codec::tests::{GO_LOGS, GO_LOGS_DIR, go_log_entry, log_segments};
use crate::codec::{self, Codec};
use crate::segment_config::tests::{
    DIR, Fault, FaultFs, INJECTED, append_entries, capture_logs, copy_go_log, corrupt_payload,
    create_file, entry_position, file_bytes, poke,
};

const TXN: &str = "wal/0.txnx";
const IDX: &str = "wal/0.idxx";

#[test]
fn test_read_only_segment() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        write_segment(&fs, 128 * 1024, 10).await;

        let ro = open(&fs).await;
        assert_eq!(ro.base_offset(), 0);
        assert_eq!(ro.last_offset(), 9);
        for i in 0..10 {
            assert_eq!(read_text(&ro, i).await, format!("entry-{i}"));
        }
        let mut buf = Vec::new();
        for offset in [100, -1] {
            let err = ro.read(offset, &mut buf).await.unwrap_err();
            assert!(matches!(err, WalError::OffsetOutOfRange { .. }), "{err}");
        }
        ro.close().await.unwrap();
    })
    .expect("compio starts");
}

/// An empty index file is rebuilt, not trusted, as the one that the close of
/// a segment that was then empty writes.
#[test]
fn test_ro_auto_recover_empty_index() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        write_segment(&fs, 128 * 1024, 10).await;
        let mut empty = Vec::new();
        Codec::V2.encode_index(&[], &mut empty);
        create_file(&fs, Path::new(IDX), &empty).await;

        let ro = open(&fs).await;
        assert_eq!(ro.last_offset(), 9);
        for i in 0..10 {
            assert_eq!(read_text(&ro, i).await, format!("entry-{i}"));
        }
        // The index was written again
        assert_eq!(file_bytes(&fs, Path::new(IDX)).await.len(), 4 + 40);
    })
    .expect("compio starts");
}

/// A segment with no record can't be opened for reads, with an index file or
/// without.
#[test]
fn test_ro_empty_segment() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        let rw = ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, 128 * 1024, 0, None)
            .await
            .unwrap();
        rw.close().await.unwrap();
        assert!(fs.open(Path::new(IDX), Access::ReadOnly).await.is_err());

        let err = ReadOnlySegment::open(fs.clone(), Path::new(DIR), 0)
            .await
            .unwrap_err();
        assert!(matches!(err, WalError::EmptySegment { .. }), "{err}");
    })
    .expect("compio starts");
}

#[test]
fn test_ro_auto_recover_broken_index() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        write_segment(&fs, 128 * 1024, 10).await;
        let mut index = file_bytes(&fs, Path::new(IDX)).await;
        index[..16].copy_from_slice(&[0x5a; 16]);
        create_file(&fs, Path::new(IDX), &index).await;

        let ro = open(&fs).await;
        assert_eq!(ro.last_offset(), 9);
        for i in 0..10 {
            assert_eq!(read_text(&ro, i).await, format!("entry-{i}"));
        }
        let mut buf = Vec::new();
        for offset in [100, -1] {
            let err = ro.read(offset, &mut buf).await.unwrap_err();
            assert!(matches!(err, WalError::OffsetOutOfRange { .. }), "{err}");
        }
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segment_new_fails_when_txn_file_is_missing() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        let err = ReadOnlySegment::open(fs.clone(), Path::new(DIR), 0)
            .await
            .unwrap_err();
        let WalError::Io {
            context, source, ..
        } = &err
        else {
            panic!("{err}");
        };
        assert_eq!(context, &"failed to open segment txn file");
        assert!(matches!(source, roble::Error::Io(e) if e.kind() == std::io::ErrorKind::NotFound));
    })
    .expect("compio starts");
}

/// A failure to read the length of the segment's file, which [`SimFs`]
/// doesn't fail.
#[test]
fn test_read_only_segment_new_fails_when_txn_file_cannot_be_statted() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        write_segment(&fs, 1024, 3).await;
        let fs = FaultFs::new(fs, TXN, Fault::Len);
        let err = ReadOnlySegment::open(fs, Path::new(DIR), 0)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                WalError::Io {
                    context: "failed to stat segment txn file",
                    ..
                }
            ),
            "{err}"
        );
        assert!(err.to_string().contains(INJECTED), "{err}");
    })
    .expect("compio starts");
}

/// A segment's file with no byte holds no record. The Go segment fails to map
/// it instead.
#[test]
fn test_read_only_segment_new_fails_when_txn_file_is_empty() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        create_file(&fs, Path::new(TXN), &[]).await;
        let err = ReadOnlySegment::open(fs.clone(), Path::new(DIR), 0)
            .await
            .unwrap_err();
        assert!(matches!(err, WalError::EmptySegment { .. }), "{err}");
    })
    .expect("compio starts");
}

/// The open fails when an operation of the filesystem fails, whichever it is,
/// but the write of a rebuilt index. From the `TestReadOnlySegmentNewFails*`
/// tests of the stat of the file, and of an unreadable index, which the
/// simulated filesystem fails rather than a directory in its way.
#[test]
fn test_read_only_segment_new_fails_on_filesystem_errors() {
    for with_index in [true, false] {
        Runtime::block_on_compio(|_| async move {
            let fs = SimFs::new();
            write_segment(&fs, 1024, 3).await;
            let txn = file_bytes(&fs, Path::new(TXN)).await;
            let mut contexts = Vec::new();
            for n in 1.. {
                if !with_index {
                    let _ = fs.remove(Path::new(IDX)).await;
                }
                create_file(&fs, Path::new(TXN), &txn).await;
                let ops = fs.ops();
                fs.fail_at(n);
                let opened = ReadOnlySegment::open(fs.clone(), Path::new(DIR), 0).await;
                fs.stop_failing();
                if fs.ops() - ops < n {
                    opened.unwrap().close().await.unwrap();
                    break;
                }
                match opened {
                    Ok(ro) => {
                        // Only the write of the rebuilt index can fail
                        assert!(!with_index);
                        ro.close().await.unwrap();
                    }
                    Err(WalError::Io { context, .. }) => contexts.push(context),
                    Err(err) => panic!("{err}"),
                }
            }
            assert!(contexts.contains(&"failed to look for segment file"));
            assert!(contexts.contains(&"failed to open segment txn file"));
            assert!(contexts.contains(&"failed to read segment txn file"));
            let index_context = if with_index {
                "failed to decode segment index file"
            } else {
                "failed to read segment file"
            };
            assert!(contexts.contains(&index_context), "{contexts:?}");
        })
        .expect("compio starts");
    }
}

/// A failure to close the index file, which [`SimFs`] doesn't fail, in each
/// format.
#[test]
fn test_read_only_segment_new_fails_when_index_cannot_be_closed() {
    for codec in Codec::SUPPORTED {
        Runtime::block_on_compio(|_| async move {
            let fs = SimFs::new();
            // A file with the extension of a format selects it
            let txn = format!("{DIR}/0{}", codec.txn_extension());
            create_file(&fs, Path::new(&txn), &[0; 1024]).await;
            write_segment(&fs, 1024, 3).await;
            let idx = format!("{DIR}/0{}", codec.idx_extension());
            let fs = FaultFs::new(fs, &idx, Fault::Close);

            let err = ReadOnlySegment::open(fs, Path::new(DIR), 0)
                .await
                .unwrap_err();
            assert!(
                matches!(
                    &err,
                    WalError::Io {
                        context: "failed to close segment index file",
                        path,
                        ..
                    } if path == Path::new(&idx)
                ),
                "{codec:?}: {err}"
            );
            assert!(err.to_string().contains(INJECTED), "{err}");
        })
        .expect("compio starts");
    }
}

#[test]
fn test_read_only_segment_new_fails_when_index_rebuild_finds_corruption() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        write_segment(&fs, 1024, 3).await;
        fs.remove(Path::new(IDX)).await.unwrap();
        corrupt_payload(
            &fs,
            Path::new(TXN),
            Codec::V2,
            entry_position(Codec::V2, 0, 1),
        )
        .await;

        let err = ReadOnlySegment::open(fs.clone(), Path::new(DIR), 0)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, WalError::Recovery { error, .. }
                if error.entry_offset == 1
                    && matches!(error.error, codec::CodecError::Corrupted { .. })),
            "{err}"
        );
        assert!(err.to_string().starts_with("failed to rebuild"), "{err}");
    })
    .expect("compio starts");
}

/// The open logs the rebuild of a missing index, as the Go segment does: its
/// start, then its end or its failure, and a failure to write the index. Not
/// in the Go tests.
#[test]
fn test_read_only_segment_open_logs_index_rebuild() {
    let line = |level: &str, message: &str| {
        format!("{level} oxia_wal::readonly_segment: {message} path={IDX}")
    };
    let rebuilding = line(
        "WARN",
        "The segment index file is missing or corrupted and the index is being rebuilt.",
    );
    let logs = capture_logs(|| {
        Runtime::block_on_compio(|_| async move {
            let fs = SimFs::new();
            write_segment(&fs, 1024, 3).await;
            fs.remove(Path::new(IDX)).await.unwrap();
            // As in test_read_only_segment_new_serves_rebuilt_index_when_it_cannot_be_written
            fs.fail_at(5);
            let ro = open(&fs).await;
            fs.stop_failing();
            ro.close().await.unwrap();
        })
        .expect("compio starts");
    });
    assert_eq!(
        logs,
        [
            rebuilding.clone(),
            line("INFO", "The segment index file has been rebuilt."),
            line(
                "WARN",
                "write recovered segment index failed. it can continue work but will retry \
                 writing after restart.",
            ),
        ]
    );

    let logs = capture_logs(|| {
        Runtime::block_on_compio(|_| async move {
            let fs = SimFs::new();
            write_segment(&fs, 1024, 3).await;
            fs.remove(Path::new(IDX)).await.unwrap();
            corrupt_payload(
                &fs,
                Path::new(TXN),
                Codec::V2,
                entry_position(Codec::V2, 0, 1),
            )
            .await;
            ReadOnlySegment::open(fs.clone(), Path::new(DIR), 0)
                .await
                .unwrap_err();
        })
        .expect("compio starts");
    });
    assert_eq!(
        logs,
        [
            rebuilding,
            line("ERROR", "The segment index file rebuild failed."),
        ]
    );
}

/// The rebuild reads a header that ends where the file ends, as the Go
/// recovery does: a corrupted one fails it. Not in the Go tests.
#[test]
fn test_read_only_segment_new_reads_header_that_ends_the_file() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        // A record that ends a header before the end of the file, of 1,025
        // bytes
        let rw = ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, 1024, 0, None)
            .await
            .unwrap();
        rw.append(0, &[7; 1025 - 2 * 12]).unwrap();
        rw.close().await.unwrap();
        fs.remove(Path::new(IDX)).await.unwrap();
        poke(&fs, Path::new(TXN), 1025 - 12, &u32::to_be_bytes(1)).await;

        let err = ReadOnlySegment::open(fs.clone(), Path::new(DIR), 0)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, WalError::Recovery { error, .. } if error.entry_offset == 1),
            "{err}"
        );
    })
    .expect("compio starts");
}

/// In V1, a record that runs past the file ends the segment, as in the Go
/// recovery: V1 has no checksum that tells a corruption from the end of the
/// records. Not in the Go tests.
#[test]
fn test_read_only_segment_new_ends_v1_segment_at_record_past_the_file() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        let txn = format!("{DIR}/0{}", Codec::V1.txn_extension());
        // A file with the V1 extension selects the V1 codec
        create_file(&fs, Path::new(&txn), &[0; 1024]).await;
        write_segment(&fs, 1024, 3).await;
        let idx = format!("{DIR}/0{}", Codec::V1.idx_extension());
        fs.remove(Path::new(&idx)).await.unwrap();
        let position = entry_position(Codec::V1, 0, 1);
        poke(&fs, Path::new(&txn), position, &u32::to_be_bytes(1 << 20)).await;

        let ro = open(&fs).await;
        assert_eq!(ro.last_offset(), 0);
        assert_eq!(read_text(&ro, 0).await, "entry-0");
    })
    .expect("compio starts");
}

/// The index rebuilt from the segment serves the reads even when it can't be
/// written back: the next open rebuilds it again.
#[test]
fn test_read_only_segment_new_serves_rebuilt_index_when_it_cannot_be_written() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        write_segment(&fs, 1024, 3).await;
        fs.remove(Path::new(IDX)).await.unwrap();
        // Looking for the file, opening it, looking for the index, reading the
        // segment, then creating the index
        fs.fail_at(5);
        let ro = open(&fs).await;
        fs.stop_failing();

        assert!(fs.open(Path::new(IDX), Access::ReadOnly).await.is_err());
        assert_eq!(ro.last_offset(), 2);
        for i in 0..3 {
            assert_eq!(read_text(&ro, i).await, format!("entry-{i}"));
        }
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segment_new_fails_when_last_record_is_corrupted() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        write_segment(&fs, 1024, 3).await;
        corrupt_payload(
            &fs,
            Path::new(TXN),
            Codec::V2,
            entry_position(Codec::V2, 0, 2),
        )
        .await;

        let err = ReadOnlySegment::open(fs.clone(), Path::new(DIR), 0)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                WalError::Record {
                    offset: 2,
                    error: codec::CodecError::Corrupted { .. },
                    ..
                }
            ),
            "{err}"
        );
    })
    .expect("compio starts");
}

/// A last record that runs past the end of the file, from a corrupted size in
/// its header or from an index that points past the file: the open reports
/// the record cut short, as the Go segment does when its mapping ends before
/// the record (`ErrOffsetOverflow`), rather than reading the size it was
/// given. Not in the Go tests.
#[test]
fn test_read_only_segment_open_fails_when_last_record_runs_past_the_file() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        write_segment(&fs, 1024, 3).await;
        let position = entry_position(Codec::V2, 0, 2);
        poke(&fs, Path::new(TXN), position, &u32::to_be_bytes(1 << 20)).await;

        let err = ReadOnlySegment::open(fs.clone(), Path::new(DIR), 0)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                WalError::Record {
                    offset: 2,
                    error: codec::CodecError::Overflow { end, len },
                    ..
                } if end == 12 + (1 << 20) && len == u64::from(1025 - position)
            ),
            "{err}"
        );
    })
    .expect("compio starts");
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        write_segment(&fs, 1024, 3).await;
        write_index(&fs, &[0, entry_position(Codec::V2, 0, 1), 1 << 20]).await;

        let err = ReadOnlySegment::open(fs.clone(), Path::new(DIR), 0)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                WalError::Record {
                    offset: 2,
                    error: codec::CodecError::Overflow { end: 12, len: 0 },
                    ..
                }
            ),
            "{err}"
        );
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segment_read_reports_corrupted_record() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        write_segment(&fs, 1024, 3).await;
        corrupt_payload(
            &fs,
            Path::new(TXN),
            Codec::V2,
            entry_position(Codec::V2, 0, 1),
        )
        .await;

        let ro = open(&fs).await;
        let mut buf = Vec::new();
        let err = ro.read(1, &mut buf).await.unwrap_err();
        assert!(
            matches!(
                err,
                WalError::Record {
                    offset: 1,
                    error: codec::CodecError::Corrupted { .. },
                    ..
                }
            ),
            "{err}"
        );
        assert!(err.to_string().contains("entryOffset: 1"), "{err}");
    })
    .expect("compio starts");
}

/// An index whose entry points to the zeros after the records: the read finds
/// a record of length zero.
#[test]
fn test_read_only_segment_read_reports_empty_record() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        write_segment(&fs, 1024, 3).await;
        write_index(&fs, &[0, 1000, entry_position(Codec::V2, 0, 2)]).await;

        let ro = open(&fs).await;
        let mut buf = Vec::new();
        let err = ro.read(1, &mut buf).await.unwrap_err();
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
    })
    .expect("compio starts");
}

/// An index whose entry points past the end of the file: the read of the entry
/// before it reads no further than the file, and the read of that entry
/// reports its record cut short, as the reads of the Go segment, which its
/// mapping bounds. Not in the Go tests.
#[test]
fn test_read_only_segment_read_bounds_records_by_the_file() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        write_segment(&fs, 1024, 3).await;
        write_index(&fs, &[0, 1 << 20, entry_position(Codec::V2, 0, 2)]).await;

        let ro = open(&fs).await;
        let mut buf = Vec::new();
        let record = ro.read(0, &mut buf).await.unwrap();
        assert_eq!(record.payload, b"entry-0");
        assert!(buf.capacity() <= 1025, "{}", buf.capacity());
        let err = ro.read(1, &mut buf).await.unwrap_err();
        assert!(
            matches!(
                err,
                WalError::Record {
                    offset: 1,
                    error: codec::CodecError::Overflow { end: 12, len: 0 },
                    ..
                }
            ),
            "{err}"
        );
    })
    .expect("compio starts");
}

/// Deleting a segment removes its files. Not in the Go tests.
#[test]
fn test_read_only_segment_delete() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        write_segment(&fs, 1024, 3).await;
        open(&fs).await.delete().await.unwrap();
        assert!(fs.list(Path::new(DIR)).await.unwrap().is_empty());
    })
    .expect("compio starts");
    // The index goes first, as in Go: a failure to remove the segment's file
    // leaves a segment whose index is rebuilt, not an index without a segment
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        write_segment(&fs, 1024, 3).await;
        let ro = open(&fs).await;
        fs.fail_at(2);
        ro.delete().await.unwrap_err();
        fs.stop_failing();
        assert!(fs.open(Path::new(IDX), Access::ReadOnly).await.is_err());
        assert_eq!(open(&fs).await.last_offset(), 2);
    })
    .expect("compio starts");
}

/// The Rust segments read the segments that the Go log writes, in both
/// formats, with the chain of CRCs across segments. The logs of
/// `TestWalGolden`. Not in the Go tests.
#[test]
fn test_read_only_segment_reads_go_segments() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        for (shard, (_, entries)) in GO_LOGS.into_iter().enumerate() {
            let dir = std::path::PathBuf::from(format!("shard-{shard}"));
            copy_go_log(&fs, shard, &dir).await;
            let mut previous_crc = 0;
            let mut next = 0;
            let go_dir = Path::new(GO_LOGS_DIR).join(format!("shard-{shard}"));
            for (base, _) in log_segments(&go_dir) {
                let ro = ReadOnlySegment::open(fs.clone(), &dir, base).await.unwrap();
                assert_eq!(ro.base_offset(), next);
                let mut buf = Vec::new();
                for offset in base..=ro.last_offset() {
                    let record = ro.read(offset, &mut buf).await.unwrap();
                    assert_eq!(record.payload, go_log_entry(offset).encode_to_vec());
                    assert_eq!(
                        record.previous_crc, previous_crc,
                        "shard {shard}, entry {offset}"
                    );
                    previous_crc = record.payload_crc;
                }
                assert_eq!(ro.last_crc(), previous_crc);
                next = ro.last_offset() + 1;
                ro.close().await.unwrap();
            }
            assert_eq!(next, entries);
        }
    })
    .expect("compio starts");
}

/// Writes a closed segment at base offset 0, of `segment_size` bytes,
/// holding the entries `entry-<i>`.
async fn write_segment(fs: &SimFs, segment_size: u32, entries: i64) {
    let rw = ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, segment_size, 0, None)
        .await
        .unwrap();
    append_entries(&rw, 0..entries);
    rw.close().await.unwrap();
}

/// Writes the index file of the segment at base offset 0, in V2, holding
/// `positions`.
async fn write_index(fs: &SimFs, positions: &[u32]) {
    let mut index = Vec::new();
    for position in positions {
        index.extend_from_slice(&position.to_be_bytes());
    }
    let mut file = Vec::new();
    Codec::V2.encode_index(&index, &mut file);
    create_file(fs, Path::new(IDX), &file).await;
}

async fn open(fs: &SimFs) -> ReadOnlySegment<SimFs> {
    ReadOnlySegment::open(fs.clone(), Path::new(DIR), 0)
        .await
        .unwrap()
}

async fn read_text<F: Fs>(ro: &ReadOnlySegment<F>, offset: i64) -> String {
    let mut buf = Vec::new();
    let record = ro.read(offset, &mut buf).await.unwrap();
    String::from_utf8(record.payload.to_vec()).unwrap()
}
