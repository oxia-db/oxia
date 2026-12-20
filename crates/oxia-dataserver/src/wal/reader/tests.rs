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

use std::rc::Rc;
use std::time::Duration;

use buffa::Message;
use oxia_proto::replication::LogEntry;
use oxia_runtime::Runtime;
use roble::FileFs;

use super::*;
use crate::wal::Options;
use crate::wal::log::tests::{OPTIONS, append_entries, entry, expected, open, simulate};
use crate::wal::readonly_segments::tests::TempDir;

#[test]
fn test_reader_append() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        for (i, value) in ["A", "B", "C"].into_iter().enumerate() {
            wal.append(&entry(i as i64, value)).await.unwrap();
        }

        let mut reverse = wal.reverse_reader();
        assert_eq!(read_all(&mut reverse).await, ["C", "B", "A"]);
        reverse.close();
        let mut forward = wal.reader(INVALID_OFFSET).unwrap();
        assert_eq!(read_all(&mut forward).await, ["A", "B", "C"]);
        let mut forward = wal.reader(1).unwrap();
        assert_eq!(read_all(&mut forward).await, ["C"]);

        let mut waiting = wal.reader(0).unwrap();
        assert_eq!(read_all(&mut waiting).await, ["B", "C"]);
        wal.append(&entry(3, "D")).await.unwrap();
        assert_eq!(read_all(&mut waiting).await, ["D"]);
        waiting.close();

        let err = wal.append(&entry(88, "E")).await.unwrap_err();
        assert!(matches!(err, WalError::InvalidNextOffset { .. }), "{err}");
        wal.close().await.unwrap();
    });
}

#[test]
fn test_reader_sees_only_synced_entries() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        for (i, value) in ["A", "B", "C"].into_iter().enumerate() {
            wal.append_async(&entry(i as i64, value), None)
                .await
                .unwrap();
        }
        assert_eq!(wal.last_offset(), INVALID_OFFSET);
        assert!(!wal.reader(INVALID_OFFSET).unwrap().has_next());
        assert!(!wal.reverse_reader().has_next());

        wal.sync().await.unwrap();
        assert_eq!(wal.last_offset(), 2);
        assert!(wal.reader(INVALID_OFFSET).unwrap().has_next());
        assert!(wal.reverse_reader().has_next());
        wal.close().await.unwrap();
    });
}

#[test]
fn test_reader_read_next() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..100, "entry").await;

        let mut reader = wal.reader(98).unwrap();
        let mut buf = Vec::new();
        let record = reader.read_next(&mut buf).await.unwrap();
        let entry = LogEntry::decode_from_slice(record.payload).unwrap();
        assert_eq!((entry.term, entry.offset), (1, 99));
        assert_eq!(entry.value, b"entry-99");
        let err = reader.read_next(&mut buf).await.unwrap_err();
        assert!(matches!(err, WalError::OffsetOutOfRange { .. }), "{err}");
        assert!(!reader.has_next());
    });
}

#[test]
fn test_reader_read_next_returns_crc() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..10, "entry").await;

        let mut reader = wal.reader(INVALID_OFFSET).unwrap();
        let mut buf = Vec::new();
        let mut previous = 0;
        while reader.has_next() {
            let record = reader.read_next(&mut buf).await.unwrap();
            assert_ne!(record.payload_crc, 0);
            assert_ne!(record.payload_crc, previous);
            assert_eq!(record.previous_crc, previous);
            previous = record.payload_crc;
        }
    });
}

#[test]
fn test_reader_read_next_fails_when_closed() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..2, "v").await;

        for mut reader in [wal.reader(INVALID_OFFSET).unwrap(), wal.reverse_reader()] {
            assert!(reader.has_next());
            reader.close();
            assert!(!reader.has_next());
            let err = reader.read_next(&mut Vec::new()).await.unwrap_err();
            assert!(matches!(err, WalError::ReaderClosed), "{err}");
        }
    });
}

#[test]
fn test_reverse_reader_read_next_fails_on_empty_wal() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        let mut reader = wal.reverse_reader();
        assert!(!reader.has_next());
        let err = reader.read_next(&mut Vec::new()).await.unwrap_err();
        assert!(matches!(err, WalError::SegmentNotFound { .. }), "{err}");
    });
}

#[test]
fn test_reader_fails_before_first_entry() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 10..12, "v").await;
        assert_eq!(wal.first_offset(), 10);

        let err = wal.reader(5).unwrap_err();
        assert!(
            matches!(
                err,
                WalError::Trimmed {
                    offset: 6,
                    first: 10
                }
            ),
            "{err}"
        );
        let mut reader = wal.reader(9).unwrap();
        assert_eq!(read_all(&mut reader).await, expected(10..12, "v"));
        let mut reverse = wal.reverse_reader();
        assert_eq!(read_all(&mut reverse).await, ["v-11", "v-10"]);
    });
}

#[test]
fn test_reader_reads_across_segments_and_recent_entries() {
    simulate(async |fs, runtime| {
        let options = Options {
            segment_size: 16 * 1024,
            sync_data: true,
        };
        let wal = open(&fs, &runtime, options).await;
        append_entries(&wal, 0..2000, "entry").await;

        let mut reader = wal.reader(INVALID_OFFSET).unwrap();
        assert_eq!(read_all(&mut reader).await, expected(0..2000, "entry"));
        let mut reverse = wal.reverse_reader();
        let mut backward = expected(0..2000, "entry");
        backward.reverse();
        assert_eq!(read_all(&mut reverse).await, backward);
    });
}

#[test]
fn test_reader_concurrent_with_appends() {
    simulate(async |fs, runtime| {
        let options = Options {
            segment_size: 16 * 1024,
            sync_data: true,
        };
        let wal = Rc::new(open(&fs, &runtime, options).await);
        const ENTRIES: i64 = 5_000;
        let value = |offset: i64| format!("{}-{offset}", "x".repeat(100));

        let readers: Vec<_> = (0..3)
            .map(|_| {
                let wal = wal.clone();
                let runtime = runtime.clone();
                runtime.clone().spawn(async move {
                    let mut reader = wal.reader(INVALID_OFFSET).unwrap();
                    let mut buf = Vec::new();
                    for offset in 0..ENTRIES {
                        while !reader.has_next() {
                            runtime.sleep(Duration::from_millis(1)).await;
                        }
                        let record = reader.read_next(&mut buf).await.unwrap();
                        let entry = LogEntry::decode_from_slice(record.payload).unwrap();
                        assert_eq!(entry.value, value(offset).as_bytes());
                    }
                })
            })
            .collect();

        for offset in 0..ENTRIES {
            let entry = LogEntry {
                term: 1,
                offset,
                value: value(offset).into_bytes(),
                ..Default::default()
            };
            wal.append_async(&entry, None).await.unwrap();
            if offset % 10 == 9 {
                wal.sync().await.unwrap();
                runtime.sleep(Duration::from_millis(1)).await;
            }
        }
        wal.sync().await.unwrap();
        for reader in readers {
            reader.await;
        }
        wal.close().await.unwrap();
    });
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_reader_on_file_fs() {
    let dir = TempDir::new("reader");
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let open = async || {
            Wal::open(FileFs, Runtime::compio(), &dir.0, OPTIONS, None, &[])
                .await
                .unwrap()
        };
        let mut backward = expected(0..2000, "entry");
        backward.reverse();

        let wal = open().await;
        append_entries(&wal, 0..2000, "entry").await;
        let mut reader = wal.reader(INVALID_OFFSET).unwrap();
        assert_eq!(read_all(&mut reader).await, expected(0..2000, "entry"));
        assert_eq!(read_all(&mut wal.reverse_reader()).await, backward);
        wal.close().await.unwrap();

        let wal = open().await;
        let mut reader = wal.reader(INVALID_OFFSET).unwrap();
        assert_eq!(read_all(&mut reader).await, expected(0..2000, "entry"));
        assert_eq!(read_all(&mut wal.reverse_reader()).await, backward);
        wal.delete().await.unwrap();
    });
}

async fn read_all<F: Fs>(reader: &mut Reader<'_, F>) -> Vec<String> {
    let mut values = Vec::new();
    let mut buf = Vec::new();
    while reader.has_next() {
        let record = reader.read_next(&mut buf).await.unwrap();
        let entry = LogEntry::decode_from_slice(record.payload).unwrap();
        values.push(String::from_utf8(entry.value).unwrap());
    }
    values
}
