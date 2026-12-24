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
use std::task::Poll;

#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

use oxia_rt::Runtime;
use roble::sim::SimFs;

use crate::INVALID_OFFSET;
use crate::WalError;
use crate::codec::Codec;
use crate::error::CodecError;
use crate::readwrite_segment::ReadWriteSegment;
use crate::readwrite_segment::tests::fixtures::{TXN, open, poll_now, run_with_disk_waits};
use crate::segment_config::tests::{DIR, append_entries, corrupt_payload, poke, read_text};

#[test]
fn test_read_write_segment_has_space() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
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
    })
    .expect("compio starts");
}

#[test]
fn test_segment_append_should_not_panic() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        let rw = open(&fs, 0, 1024, None).await;
        append_entries(&rw, 0..51);
        let err = rw.append(51, b"entry-51").unwrap_err();
        assert!(matches!(err, WalError::SegmentFull { size: 8 }), "{err}");
    })
    .expect("compio starts");
}

/// A read from the file goes on while appends do. From
/// `TestReadWriteSegmentReadConcurrentWithAppendAndClose`, without the close,
/// which takes the segment, and can't run beside a read.
#[test]
fn test_read_write_segment_read_concurrent_with_append() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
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
    })
    .expect("compio starts");
}

/// The open fails, and leaves nothing open, when an operation of the
/// filesystem fails, whichever it is, and opens once it works again. From
/// the `TestReadWriteSegmentNewFails*` tests of the directory, the creation
/// of the file, and its extension to the segment size, which the simulated
/// filesystem fails rather than its permissions.
#[test]
fn test_read_write_segment_open_fails_on_filesystem_errors() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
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
    })
    .expect("compio starts");
}

#[test]
fn test_read_write_segment_read_reports_corrupted_record() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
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
                    error: CodecError::Corrupted { .. },
                    ..
                }
            ),
            "{err}"
        );
        assert!(err.to_string().contains("entryOffset: 0"), "{err}");
    })
    .expect("compio starts");
}

#[test]
fn test_read_write_segment_read_reports_empty_record() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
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
                    error: CodecError::EmptyPayload,
                    ..
                }
            ),
            "{err}"
        );
    })
    .expect("compio starts");
}

/// A read of an entry that the segment doesn't hold fails.
#[test]
fn test_read_write_segment_read_rejects_offset_outside_segment() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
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
    })
    .expect("compio starts");
}

/// A read from the file fails when the file can't be read.
#[test]
fn test_read_write_segment_read_fails_when_file_cannot_be_read() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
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
    })
    .expect("compio starts");
}

#[test]
fn test_read_write_segment_append_rejects_empty_payload() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        let rw = open(&fs, 0, 1024, None).await;
        let err = rw.append(0, b"").unwrap_err();
        assert!(matches!(err, WalError::EmptyPayload), "{err}");
        assert_eq!(rw.last_offset(), INVALID_OFFSET);
    })
    .expect("compio starts");
}

/// Once warm, an append, a read from the tail and a read from the file
/// allocate nothing (D39). The Go segment allocates nothing either: it copies
/// into its mapping.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_read_write_segment_does_not_allocate() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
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
    })
    .expect("compio starts");
}
