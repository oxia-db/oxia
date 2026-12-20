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

use crate::wal::log::tests::fixtures::*;

#[test]
fn test_wal_trim() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(
            (wal.first_offset(), wal.last_offset()),
            (INVALID_OFFSET, INVALID_OFFSET)
        );
        append_entries(&wal, 0..100, "entry").await;
        assert_eq!((wal.first_offset(), wal.last_offset()), (0, 99));

        wal.trim(50, wal.generation(), async || Ok(()))
            .await
            .unwrap();
        assert_eq!((wal.first_offset(), wal.last_offset()), (50, 99));
        assert_eq!(read_forward(&wal, 49).await, expected(50..100, "entry"));
        let mut backward = expected(50..100, "entry");
        backward.reverse();
        assert_eq!(read_backward(&wal).await, backward);
        let err = wal.reader(48).unwrap_err();
        assert!(
            matches!(
                err,
                WalError::Trimmed {
                    offset: 49,
                    first: 50
                }
            ),
            "{err}"
        );
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_trim_in_current_segment_deletes_all_read_only_segments() {
    simulate(async |fs, runtime| {
        let options = Options {
            segment_size: 128,
            sync_data: true,
        };
        let wal = open(&fs, &runtime, options).await;
        append_entries(&wal, 0..20, "entry").await;
        let segments = list_segments(&fs, Path::new(DIR)).await.unwrap();
        assert!(segments.len() > 2);
        let current = *segments.last().unwrap();
        assert!(current < wal.last_offset());

        let trim_offset = current + 1;
        wal.trim(trim_offset, wal.generation(), async || Ok(()))
            .await
            .unwrap();
        assert_eq!(wal.first_offset(), trim_offset);
        assert_eq!(list_segments(&fs, Path::new(DIR)).await.unwrap(), [current]);
        assert_eq!(
            read_forward(&wal, trim_offset - 1).await,
            expected(trim_offset..20, "entry")
        );
        wal.close().await.unwrap();

        // After a restart, the log starts from the current segment.
        let wal = open(&fs, &runtime, options).await;
        assert_eq!((wal.first_offset(), wal.last_offset()), (current, 19));
        assert_eq!(
            read_forward(&wal, current - 1).await,
            expected(current..20, "entry")
        );
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_trim_skips_older_generation_and_first_offset() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..100, "entry").await;
        let generation = wal.generation();
        wal.truncate(90).await.unwrap();
        assert_eq!(wal.generation(), generation + 1);
        let flushed = Cell::new(false);
        let flush = async || {
            flushed.set(true);
            Ok(())
        };
        wal.trim(50, generation, flush).await.unwrap();
        assert_eq!(wal.first_offset(), 0);
        wal.trim(0, wal.generation(), flush).await.unwrap();
        assert_eq!(wal.first_offset(), 0);
        assert!(!flushed.get());
        wal.close().await.unwrap();

        let err = wal.trim(50, wal.generation(), flush).await.unwrap_err();
        assert!(matches!(err, WalError::Closed), "{err}");
    });
}

#[test]
fn test_wal_trim_fails_without_segment_to_append_to() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..10, "entry").await;
        wal.state.borrow_mut().current = None;
        let err = wal
            .trim(5, wal.generation(), async || Ok(()))
            .await
            .unwrap_err();
        assert!(matches!(err, WalError::Closed), "{err}");
    });
}
