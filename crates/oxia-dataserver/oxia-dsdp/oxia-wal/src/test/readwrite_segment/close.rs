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

use roble::Fs;

use oxia_rt::Runtime;
use roble::sim::SimFs;

use crate::WalError;
use crate::codec::Codec;
use crate::readwrite_segment::tests::fixtures::open;
use crate::segment_config::tests::{Crash, DIR, append_entries, crash, create_file};

/// A close after a failed truncation zeroes the dropped records, as Go's
/// zeroes reach its mapping, so they don't come back on the next open.
#[test]
fn test_read_write_segment_close_zeroes_after_failed_truncate() {
    for n in [2, 3] {
        Runtime::block_on_compio(|_| async move {
            let fs = SimFs::new();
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
        })
        .expect("compio starts");
    }
}

/// The close fails when its write of the tail, or of the index file, does.
#[test]
fn test_read_write_segment_close_reports_index_write_failure() {
    for codec in Codec::SUPPORTED {
        for n in 1..=3 {
            Runtime::block_on_compio(|_| async move {
                let fs = SimFs::new();
                let txn = PathBuf::from(format!("wal/0{}", codec.txn_extension()));
                create_file(&fs, &txn, &[0; 1024]).await;
                let rw = open(&fs, 0, 1024, None).await;
                rw.append(0, b"entry-0").unwrap();
                // The write of the tail, the creation of the index file, and
                // its write
                fs.fail_at(n);
                let err = rw.close().await.unwrap_err();
                assert!(matches!(err, WalError::Io { .. }), "{codec:?}: {err}");
            })
            .expect("compio starts");
        }
    }
}

/// Deleting a segment removes its files. Not in the Go tests.
#[test]
fn test_read_write_segment_delete() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        crash(&fs, Crash::PowerLoss, |fs, _| async move {
            let rw = open(&fs, 0, 1024, None).await;
            append_entries(&rw, 0..2);
            rw.delete().await.unwrap();
            assert!(fs.list(Path::new(DIR)).await.unwrap().is_empty());
        })
        .await;
        assert!(fs.list(Path::new(DIR)).await.unwrap().is_empty());
    })
    .expect("compio starts");
}
