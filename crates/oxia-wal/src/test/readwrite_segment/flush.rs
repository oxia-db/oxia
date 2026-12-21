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

use oxia_rt::Runtime;
use roble::sim::SimFs;

use crate::WalError;
use crate::readwrite_segment::ReadWriteSegment;
use crate::readwrite_segment::tests::fixtures::{
    TXN, file_record, open, poll_now, run_with_disk_waits,
};
use crate::segment_config::tests::{
    Crash, DIR, Fault, FaultFs, INJECTED, append_entries, crash, read_text,
};

/// Appends and reads go on while a flush waits on the disk, and the reads see
/// what the flush is writing, and what it isn't: the flusher must not block
/// the appends or the tailing reads for the duration of the sync. From
/// `TestReadWriteSegment_ConcurrentAppendReadFlush`, with the disk waits of a
/// simulation rather than goroutines.
#[test]
fn test_read_write_segment_concurrent_append_read_flush() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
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
    })
    .expect("compio starts");
}

/// A flush that starts while one runs waits for it, then writes what was
/// appended since. Not in the Go tests, whose msyncs run side by side.
#[test]
fn test_read_write_segment_flush_waits_for_running_flush() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        crash(&fs, Crash::PowerLoss, |fs, _| async move {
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
        })
        .await;
        let rw = open(&fs, 0, 1024, None).await;
        assert_eq!(rw.last_offset(), 1);
        assert_eq!(read_text(&rw, 1).await, "entry-1");
    })
    .expect("compio starts");
}

/// What a flush synced survives a power loss, and what was appended after it
/// doesn't. A new segment's file survives once `sync_file_if_needed` has
/// synced it, and its directory (D22). Not in the Go tests.
#[test]
fn test_read_write_segment_flush_is_durable() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        crash(&fs, Crash::PowerLoss, |fs, _| async move {
            open(&fs, 0, 1024, None).await
        })
        .await;
        assert_eq!(fs.durable(Path::new(TXN)), None);

        crash(&fs, Crash::PowerLoss, |fs, _| async move {
            let rw = open(&fs, 0, 1024, None).await;
            rw.sync_file_if_needed().await.unwrap();
            // Once
            let ops = fs.ops();
            rw.sync_file_if_needed().await.unwrap();
            assert_eq!(fs.ops(), ops);

            append_entries(&rw, 0..3);
            rw.flush().await.unwrap();
            append_entries(&rw, 3..5);
            rw
        })
        .await;

        let rw = open(&fs, 0, 1024, None).await;
        assert_eq!(rw.last_offset(), 2);
        assert_eq!(read_text(&rw, 2).await, "entry-2");
        let ops = fs.ops();
        rw.sync_file_if_needed().await.unwrap();
        assert_eq!(fs.ops(), ops + 2);
        rw.sync_file_if_needed().await.unwrap();
        assert_eq!(fs.ops(), ops + 2);
    })
    .expect("compio starts");
}

/// A flush syncs the file's data, as the Go segment's msync does, and
/// the sync of a new file is a full one, as the Go segment's fsync. [`SimFs`]
/// doesn't tell the two apart: failing the data syncs alone fails the flush,
/// and not the sync of the new file. Not in the Go tests.
#[test]
fn test_read_write_segment_flush_syncs_data() {
    Runtime::block_on_compio(|_| async move {
        let fs = FaultFs::new(SimFs::new(), TXN, Fault::SyncData);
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
    })
    .expect("compio starts");
}

/// A flush with nothing new to write or sync does nothing. Not in the Go
/// tests, whose flush always syncs the mapping.
#[test]
fn test_read_write_segment_flush_without_new_records() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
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
    })
    .expect("compio starts");
}

/// A flush whose write or sync fails leaves its records to the next one, which
/// writes them again before it syncs. Not in the Go tests.
#[test]
fn test_read_write_segment_flush_failure_is_retried() {
    Runtime::block_on_compio(|_| async move {
        let expected = [
            "failed to write segment file",
            "failed to sync segment file",
        ];
        for (n, expected) in (1..).zip(expected) {
            let fs = SimFs::new();
            crash(&fs, Crash::PowerLoss, move |fs, _| async move {
                let rw = open(&fs, 0, 1024, None).await;
                rw.sync_file_if_needed().await.unwrap();
                append_entries(&rw, 0..3);
                fs.fail_at(n);
                let err = rw.flush().await.unwrap_err();
                fs.stop_failing();
                assert!(err.to_string().starts_with(expected), "{err}");
                assert_eq!(read_text(&rw, 2).await, "entry-2");

                let ops = fs.ops();
                rw.flush().await.unwrap();
                assert_eq!(fs.ops(), ops + 2);
                rw
            })
            .await;
            let rw = open(&fs, 0, 1024, None).await;
            assert_eq!(rw.last_offset(), 2);
        }
    })
    .expect("compio starts");
}

#[test]
fn test_read_write_segment_write_leaves_sync_to_flush() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        crash(&fs, Crash::PowerLoss, |fs, _| async move {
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
            rw
        })
        .await;
        let rw = open(&fs, 0, 1024, None).await;
        assert_eq!(rw.last_offset(), 2);
    })
    .expect("compio starts");
}

/// What a write left unsynced survives the crash of the process, and not a
/// power loss.
#[test]
fn test_read_write_segment_write_is_lost_without_flush() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        crash(&fs, Crash::Process, |fs, _| async move {
            let rw = open(&fs, 0, 1024, None).await;
            rw.sync_file_if_needed().await.unwrap();
            append_entries(&rw, 0..3);
            rw.write().await.unwrap();
            rw
        })
        .await;
        crash(&fs, Crash::PowerLoss, |fs, _| async move {
            let rw = open(&fs, 0, 1024, None).await;
            assert_eq!(rw.last_offset(), 2);
            rw
        })
        .await;
        let rw = open(&fs, 0, 1024, None).await;
        assert_eq!(rw.last_offset(), -1);
    })
    .expect("compio starts");
}

#[test]
fn test_read_write_segment_write_failure_is_retried() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        crash(&fs, Crash::PowerLoss, |fs, _| async move {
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
            rw
        })
        .await;
        let rw = open(&fs, 0, 1024, None).await;
        assert_eq!(rw.last_offset(), 2);
    })
    .expect("compio starts");
}

/// A sync of a new file that fails is done again by the next call: the sync
/// of the file, or of its directory.
#[test]
fn test_read_write_segment_sync_file_if_needed_reports_sync_failure() {
    Runtime::block_on_compio(|_| async move {
        for n in [1, 2] {
            let fs = SimFs::new();
            crash(&fs, Crash::PowerLoss, move |fs, _| async move {
                let rw = open(&fs, 0, 1024, None).await;
                fs.fail_at(n);
                rw.sync_file_if_needed().await.unwrap_err();
                fs.stop_failing();
                let ops = fs.ops();
                rw.sync_file_if_needed().await.unwrap();
                assert_eq!(fs.ops(), ops + 2);
                rw
            })
            .await;
            assert_eq!(fs.durable(Path::new(TXN)).map(|b| b.len()), Some(1025));
        }
    })
    .expect("compio starts");
}
