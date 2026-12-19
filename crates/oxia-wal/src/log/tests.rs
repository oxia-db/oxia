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

#![cfg_attr(not(test), allow(dead_code, unused_imports))]
// Test code, which the `test-util` feature builds outside `cfg(test)` too.
#![allow(
    clippy::must_use_candidate,
    clippy::unwrap_used,
    clippy::wildcard_imports
)]
#![allow(missing_docs)]

use std::cell::Cell;
use std::ops::Range;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use oxia_metric::labels_for_shard;
use oxia_runtime::Simulation;
use roble::sim::SimFs;
use roble::{Access, Disk, FileFs, WriteBuf};

use super::*;
use crate::codec::tests::{GO_LOG_SEGMENT_SIZE, GO_LOGS, GO_LOGS_DIR, go_log_entry};
use crate::readonly_segments::tests::TempDir;
use crate::segment_config::tests::{
    DIR, Fault, FaultFs, INJECTED, capture_logs, copy_go_log, create_file, file_bytes,
};

pub(crate) const OPTIONS: Options = Options {
    segment_size: 4096,
    sync_data: true,
};

const NO_SYNC: Options = Options {
    segment_size: 4096,
    sync_data: false,
};

const SMALL: Options = Options {
    segment_size: 128,
    sync_data: false,
};

const PAYLOAD: &str = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";

#[test]
fn test_wal_append() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        for (i, value) in ["A", "B", "C"].into_iter().enumerate() {
            wal.append(&entry(i as i64, value)).await.unwrap();
        }
        assert_eq!(wal.first_offset(), 0);
        assert_eq!(wal.last_offset(), 2);
        assert_eq!(values(&wal, 0..3).await, ["A", "B", "C"]);

        let err = wal.append(&entry(88, "E")).await.unwrap_err();
        assert!(matches!(
            err,
            WalError::InvalidNextOffset {
                offset: 88,
                expected: 3
            }
        ));
        assert_eq!(
            err.to_string(),
            "invalid next offset in wal: 88, where 3 is next"
        );
        assert_eq!(wal.last_offset(), 2);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_append_async() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        for (i, value) in ["A", "B", "C"].into_iter().enumerate() {
            wal.append_async(&entry(i as i64, value), None)
                .await
                .unwrap();
        }
        assert_eq!(wal.last_offset(), INVALID_OFFSET);
        assert_eq!(values(&wal, 0..3).await, ["A", "B", "C"]);

        wal.sync().await.unwrap();
        assert_eq!(wal.last_offset(), 2);
        let ops = fs.ops();
        wal.sync().await.unwrap();
        assert_eq!(fs.ops(), ops);
        fs.crash();
        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.last_offset(), 2);
    });
}

#[test]
fn test_wal_append_returns_chained_crc() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        let first = wal.append(&entry(0, "A")).await.unwrap();
        let second = wal.append_async(&entry(1, "B"), None).await.unwrap();
        let crcs = crcs(&wal, 0..2).await;
        assert_eq!(crcs, [(0, first), (first, second)]);
    });
}

#[test]
fn test_wal_rollover() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..300, PAYLOAD).await;
        assert!(list_segments(&fs, Path::new(DIR)).await.unwrap().len() > 3);
        for i in (0..300).rev() {
            assert_eq!(value(&wal, i).await, format!("{PAYLOAD}-{i}"));
        }
        assert_eq!(values(&wal, 0..300).await, expected(0..300, PAYLOAD));
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_golden() {
    simulate(async |fs, runtime| {
        for (shard, (formats, entries)) in GO_LOGS.into_iter().enumerate() {
            let dir = Path::new("logs").join(format!("shard-{shard}"));
            if formats[0] == Codec::V1 {
                create_file(
                    &fs,
                    &dir.join(format!("0{}", Codec::V1.txn_extension())),
                    &[],
                )
                .await;
            }
            let options = Options {
                segment_size: GO_LOG_SEGMENT_SIZE as u32,
                sync_data: true,
            };
            let wal = Wal::open(fs.clone(), runtime.clone(), &dir, options, None, &[])
                .await
                .unwrap();
            for offset in 0..entries {
                wal.append(&go_log_entry(offset)).await.unwrap();
            }
            wal.close().await.unwrap();

            let go = Path::new("go").join(format!("shard-{shard}"));
            copy_go_log(&fs, shard, &go).await;
            let names = file_names(&fs, &go).await;
            assert_eq!(file_names(&fs, &dir).await, names, "shard {shard}");
            for name in names {
                assert_eq!(
                    file_bytes(&fs, &dir.join(&name)).await,
                    file_bytes(&fs, &go.join(&name)).await,
                    "shard {shard}: {name}"
                );
            }
        }
    });
}

#[test]
fn test_wal_truncate() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        let input = ["A", "B", "C", "D", "E"];
        for (i, value) in input.into_iter().enumerate() {
            wal.append(&entry(i as i64, value)).await.unwrap();
        }
        assert_eq!(wal.truncate(2).await.unwrap(), 2);
        wal.close().await.unwrap();

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.last_offset(), 2);
        assert_eq!(values(&wal, 0..3).await, input[..3]);
        assert!(matches!(
            wal.read(3, &mut Vec::new()).await,
            Err(WalError::OffsetOutOfRange { offset: 3, .. })
        ));
    });
}

#[test]
fn test_wal_truncate_clear() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.first_offset(), INVALID_OFFSET);
        assert_eq!(wal.last_offset(), INVALID_OFFSET);
        wal.append(&entry(3, "")).await.unwrap();
        wal.append(&entry(4, "")).await.unwrap();
        assert_eq!(wal.first_offset(), 3);
        assert_eq!(wal.last_offset(), 4);

        assert_eq!(wal.truncate(INVALID_OFFSET).await.unwrap(), INVALID_OFFSET);
        assert_eq!(wal.first_offset(), INVALID_OFFSET);
        assert_eq!(wal.last_offset(), INVALID_OFFSET);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_truncate_empty() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.truncate(5).await.unwrap(), INVALID_OFFSET);
    });
}

#[test]
fn test_wal_reopen() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..5, "v").await;
        wal.close().await.unwrap();

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.first_offset(), 0);
        assert_eq!(wal.last_offset(), 4);
        assert_eq!(values(&wal, 0..5).await, expected(0..5, "v"));
    });
}

#[test]
fn test_wal_reopen_keeps_a_new_segment_across_a_crash() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        wal.close().await.unwrap();

        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..5, "v").await;
        drop(wal);
        fs.crash();

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.first_offset(), 0);
        assert_eq!(wal.last_offset(), 4);
        assert_eq!(values(&wal, 0..5).await, expected(0..5, "v"));
    });
}

#[test]
fn test_wal_reopen_after_rollovers() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..300, PAYLOAD).await;
        wal.close().await.unwrap();

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.first_offset(), 0);
        assert_eq!(wal.last_offset(), 299);
        assert_eq!(values(&wal, 0..300).await, expected(0..300, PAYLOAD));
        append_entries(&wal, 300..310, PAYLOAD).await;
        crcs_chain(&wal, 0..310).await;
    });
}

#[test]
fn test_wal_clear() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..100, PAYLOAD).await;
        assert_eq!(wal.first_offset(), 0);
        assert_eq!(wal.last_offset(), 99);

        wal.clear().await.unwrap();
        assert_eq!(wal.first_offset(), INVALID_OFFSET);
        assert_eq!(wal.last_offset(), INVALID_OFFSET);
        assert_eq!(list_segments(&fs, Path::new(DIR)).await.unwrap(), [0]);

        for i in 250..300 {
            wal.append(&entry(i, &format!("entry-{i}"))).await.unwrap();
            assert_eq!(wal.first_offset(), 250);
            assert_eq!(wal.last_offset(), i);
        }
        for i in 250..300 {
            assert_eq!(value(&wal, i).await, format!("entry-{i}"));
        }
        assert!(matches!(
            wal.read(249, &mut Vec::new()).await,
            Err(WalError::SegmentNotFound { offset: 249 })
        ));
        wal.close().await.unwrap();

        fs.crash();
        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.first_offset(), 250);
        assert_eq!(wal.last_offset(), 299);
    });
}

#[test]
fn test_wal_delete() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..100, PAYLOAD).await;
        wal.delete().await.unwrap();
        assert!(fs.list(Path::new(DIR)).await.unwrap().is_empty());
        fs.crash();
        assert!(fs.list(Path::new(DIR)).await.unwrap().is_empty());

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.first_offset(), INVALID_OFFSET);
        assert_eq!(wal.last_offset(), INVALID_OFFSET);
    });
}

#[test]
fn test_wal_append_async_with_previous_crc() {
    simulate(async |fs, runtime| {
        let continuous = Wal::open(
            fs.clone(),
            runtime.clone(),
            Path::new("a"),
            OPTIONS,
            None,
            &[],
        )
        .await
        .unwrap();
        append_entries(&continuous, 0..20, "entry").await;
        let expected = crcs(&continuous, 0..20).await;

        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..10, "entry").await;
        let crc_at_9 = crcs(&wal, 9..10).await[0].1;
        wal.clear().await.unwrap();

        let crc_at_10 = wal
            .append_async(&entry(10, "entry-10"), Some(crc_at_9))
            .await
            .unwrap();
        wal.sync().await.unwrap();
        append_entries(&wal, 11..20, "entry").await;
        assert_eq!(crc_at_10, expected[10].1);
        assert_eq!(crcs(&wal, 10..20).await, expected[10..]);
    });
}

#[test]
fn test_wal_truncate_keeps_crc_chain() {
    let large = Options {
        segment_size: 64 * 1024,
        sync_data: true,
    };
    for (payload, options, older_segment) in [("x", large, false), (PAYLOAD, OPTIONS, true)] {
        simulate(async |fs, runtime| {
            let expected = Wal::open(
                fs.clone(),
                runtime.clone(),
                Path::new("a"),
                options,
                None,
                &[],
            )
            .await
            .unwrap();
            append_entries(&expected, 0..51, payload).await;
            append_entries(&expected, 51..60, "term-2").await;
            let expected = crcs(&expected, 0..60).await;

            let wal = open(&fs, &runtime, options).await;
            append_entries(&wal, 0..300, payload).await;
            assert_eq!(wal.current().unwrap().base_offset() > 50, older_segment);
            assert_eq!(wal.truncate(50).await.unwrap(), 50);
            append_entries(&wal, 51..60, "term-2").await;
            assert_eq!(crcs(&wal, 0..60).await, expected);
            wal.close().await.unwrap();

            let wal = open(&fs, &runtime, options).await;
            assert_eq!(wal.last_offset(), 59);
            assert_eq!(crcs(&wal, 0..60).await, expected);
        });
    }
}

#[test]
fn test_wal_rollover_without_sync() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, NO_SYNC).await;
        append_entries(&wal, 0..300, PAYLOAD).await;
        assert!(wal.state.borrow().pending_close.is_empty());
        assert_eq!(wal.last_offset(), 299);
        assert_eq!(values(&wal, 0..300).await, expected(0..300, PAYLOAD));
        wal.close().await.unwrap();

        let wal = open(&fs, &runtime, NO_SYNC).await;
        assert_eq!(wal.last_offset(), 299);
        assert_eq!(values(&wal, 0..300).await, expected(0..300, PAYLOAD));
    });
}

#[test]
fn test_wal_sync_off_writes_without_syncing() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, NO_SYNC).await;
        wal.append(&entry(0, "A")).await.unwrap();
        assert_eq!(wal.last_offset(), 0);
        let reopened = open(&fs, &runtime, NO_SYNC).await;
        assert_eq!(reopened.last_offset(), 0);
        fs.crash();
        let wal = open(&fs, &runtime, NO_SYNC).await;
        assert_eq!(wal.last_offset(), INVALID_OFFSET);
    });
}

#[test]
fn test_wal_rollover_defers_file_sync() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..300, PAYLOAD).await;
        assert_eq!(wal.last_offset(), 299);
        fs.crash();

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.last_offset(), 299);
        assert_eq!(values(&wal, 0..300).await, expected(0..300, PAYLOAD));
    });
}

#[test]
fn test_wal_rollover_keeps_pending_segments_readable() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_rolled_over(&wal).await;
        assert_eq!(values(&wal, 0..60).await, expected(0..60, PAYLOAD));

        wal.sync().await.unwrap();
        assert!(wal.state.borrow().pending_close.is_empty());
        assert_eq!(values(&wal, 0..60).await, expected(0..60, PAYLOAD));
        wal.close().await.unwrap();

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.last_offset(), 59);
        assert_eq!(values(&wal, 0..60).await, expected(0..60, PAYLOAD));
    });
}

#[test]
fn test_wal_truncate_drains_pending_segments() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_rolled_over(&wal).await;
        assert_eq!(wal.truncate(20).await.unwrap(), 20);
        assert_eq!(wal.last_offset(), 20);
        assert!(wal.state.borrow().pending_close.is_empty());
        assert_eq!(values(&wal, 0..21).await, expected(0..21, PAYLOAD));
        assert!(wal.read(21, &mut Vec::new()).await.is_err());
    });
}

#[test]
fn test_wal_rebuilds_missing_index() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..300, PAYLOAD).await;
        wal.close().await.unwrap();
        let mut removed = 0;
        for name in file_names(&fs, Path::new(DIR)).await {
            if name.ends_with(Codec::V2.idx_extension()) {
                fs.remove(&Path::new(DIR).join(name)).await.unwrap();
                removed += 1;
            }
        }
        assert!(removed > 0);

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.last_offset(), 299);
        assert_eq!(values(&wal, 0..300).await, expected(0..300, PAYLOAD));
    });
}

#[test]
fn test_wal_recover_after_lost_rolled_over_segment() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..300, PAYLOAD).await;
        wal.close().await.unwrap();
        let segments = list_segments(&fs, Path::new(DIR)).await.unwrap();
        assert!(segments.len() >= 3);
        let (lost, last) = (segments[segments.len() - 2], segments[segments.len() - 1]);
        lose_content(&fs, lost).await;
        fs.remove(&idx_path(last)).await.unwrap();

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.first_offset(), 0);
        assert_eq!(wal.last_offset(), lost - 1);
        assert!(
            !list_segments(&fs, Path::new(DIR))
                .await
                .unwrap()
                .contains(&last)
        );
        append_entries(&wal, lost..lost + 10, "recovered").await;
        let mut values_after = expected(0..lost, PAYLOAD);
        values_after.extend(expected(lost..lost + 10, "recovered"));
        assert_eq!(values(&wal, 0..lost + 10).await, values_after);
        wal.close().await.unwrap();

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.last_offset(), lost + 9);
        assert_eq!(values(&wal, 0..lost + 10).await, values_after);
    });
}

#[test]
fn test_wal_recover_logs_discarded_segment() {
    let (mut lost, mut discarded) = (0, 0);
    let logs = capture_logs(|| {
        simulate(async |fs, runtime| {
            let segments = write_with_lost_preceding(&fs, &runtime).await;
            lost = segments[segments.len() - 2];
            discarded = segments[segments.len() - 1];
            open(&fs, &runtime, SMALL).await;
        });
    });
    assert_eq!(
        logs,
        [
            format!(
                "WARN oxia_wal::readonly_segment: The segment index file is missing or corrupted and the index is being rebuilt. path=wal/{lost}.idxx"
            ),
            format!(
                "WARN oxia_wal::log: Discarding trailing wal segment that follows a segment with no entries. wal_path=wal base_offset={discarded}"
            ),
        ]
    );
}

#[test]
fn test_wal_recover_after_all_segments_lost() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..300, PAYLOAD).await;
        wal.close().await.unwrap();
        let segments = list_segments(&fs, Path::new(DIR)).await.unwrap();
        assert!(segments.len() >= 3);
        for segment in segments {
            lose_content(&fs, segment).await;
        }

        let wal = open(&fs, &runtime, OPTIONS).await;
        assert_eq!(wal.first_offset(), INVALID_OFFSET);
        assert_eq!(wal.last_offset(), INVALID_OFFSET);
        assert_eq!(list_segments(&fs, Path::new(DIR)).await.unwrap(), [0]);
        append_entries(&wal, 0..10, "entry").await;
        assert_eq!(values(&wal, 0..10).await, expected(0..10, "entry"));
    });
}

#[test]
fn test_wal_discarded_entries_not_resurrected() {
    simulate(async |fs, runtime| {
        let commit_offset: CommitOffset = Rc::new(|| 2);
        let open_committed = async || {
            Wal::open(
                fs.clone(),
                runtime.clone(),
                Path::new(DIR),
                OPTIONS,
                Some(commit_offset.clone()),
                &[],
            )
            .await
            .unwrap()
        };
        let wal = open_committed().await;
        for i in 0..=5 {
            wal.append(&entry(i, &format!("term-1-entry-{i}")))
                .await
                .unwrap();
        }
        wal.close().await.unwrap();
        corrupt(&fs, &txn_path(0), b"term-1-entry-3").await;

        let wal = open_committed().await;
        assert_eq!(wal.last_offset(), 2);
        wal.append(&entry(3, "term-2-entry-3")).await.unwrap();
        wal.close().await.unwrap();

        let wal = open_committed().await;
        assert_eq!(wal.last_offset(), 3);
        assert_eq!(
            values(&wal, 0..4).await,
            [
                "term-1-entry-0",
                "term-1-entry-1",
                "term-1-entry-2",
                "term-2-entry-3"
            ]
        );
    });
}

#[test]
fn test_wal_truncate_below_all_segments() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        wal.clear().await.unwrap();
        append_entries(&wal, 100..300, PAYLOAD).await;
        assert_eq!(wal.truncate(50).await.unwrap(), INVALID_OFFSET);
        assert_eq!(wal.first_offset(), INVALID_OFFSET);
        assert_eq!(wal.last_offset(), INVALID_OFFSET);

        append_entries(&wal, 51..55, "entry").await;
        assert_eq!(wal.first_offset(), 51);
        assert_eq!(wal.last_offset(), 54);
        assert_eq!(values(&wal, 51..55).await, expected(51..55, "entry"));
    });
}

#[test]
fn test_wal_truncate_evicts_cached_segments() {
    simulate(async |fs, runtime| {
        let options = Options {
            segment_size: 1024,
            sync_data: false,
        };
        let wal = open(&fs, &runtime, options).await;
        append_entries(&wal, 0..100, "old").await;
        forget_recent(&wal);
        value(&wal, 0).await;
        value(&wal, 50).await;
        assert_eq!(
            format!("{:?}", wal.read_only())
                .matches("open: [0, ")
                .count(),
            1
        );

        assert_eq!(wal.truncate(30).await.unwrap(), 30);
        append_entries(&wal, 31..131, "new-term").await;
        let mut values_after = expected(0..31, "old");
        values_after.extend(expected(31..131, "new-term"));
        assert_eq!(values(&wal, 0..131).await, values_after);
    });
}

#[test]
fn test_wal_read_does_not_block_appends() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..100, PAYLOAD).await;
        forget_recent(&wal);
        let mut buf = Vec::new();
        let mut read = pin!(wal.read(0, &mut buf));
        fs.pause_at(1);
        assert!(poll_now(read.as_mut()).is_pending());
        append_entries(&wal, 100..110, PAYLOAD).await;
        let record = read.await.unwrap();
        assert_eq!(
            LogEntry::decode_from_slice(record.payload).unwrap().offset,
            0
        );
    });
}

#[test]
fn test_wal_read_keeps_segment_that_sync_closes() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..30, PAYLOAD).await;
        let base_offset = wal.current().unwrap().base_offset();
        let mut offset = 30;
        while wal.current().unwrap().base_offset() == base_offset {
            wal.append_async(&entry(offset, PAYLOAD), None)
                .await
                .unwrap();
            offset += 1;
        }
        forget_recent(&wal);
        let mut buf = Vec::new();
        let mut read = pin!(wal.read(base_offset, &mut buf));
        fs.pause_at(1);
        assert!(poll_now(read.as_mut()).is_pending());
        wal.sync().await.unwrap();
        assert!(!fs.list(Path::new(DIR)).await.unwrap().iter().any(|e| {
            e.name.to_str() == Some(&format!("{base_offset}{}", Codec::V2.idx_extension()))
        }));
        read.await.unwrap();
        assert!(fs.list(Path::new(DIR)).await.unwrap().iter().any(|e| {
            e.name.to_str() == Some(&format!("{base_offset}{}", Codec::V2.idx_extension()))
        }));
    });
}

#[test]
fn test_wal_truncate_waits_for_reads() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..100, PAYLOAD).await;
        forget_recent(&wal);
        let mut buf = Vec::new();
        let mut read = pin!(wal.read(0, &mut buf));
        fs.pause_at(1);
        assert!(poll_now(read.as_mut()).is_pending());
        let mut truncate = pin!(wal.truncate(0));
        assert!(poll_now(truncate.as_mut()).is_pending());
        read.await.unwrap();
        assert_eq!(truncate.await.unwrap(), 0);
    });
}

#[test]
fn test_wal_truncate_waits_for_sync() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..2, "v").await;
        wal.append_async(&entry(2, "v-2"), None).await.unwrap();
        let mut sync = pin!(wal.sync());
        fs.pause_at(1);
        assert!(poll_now(sync.as_mut()).is_pending());
        let mut truncate = pin!(wal.truncate(1));
        assert!(poll_now(truncate.as_mut()).is_pending());
        sync.await.unwrap();
        assert_eq!(truncate.await.unwrap(), 1);
        assert_eq!(wal.last_offset(), 1);
    });
}

#[test]
fn test_wal_close_waits_for_sync() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_rolled_over(&wal).await;
        let mut sync = pin!(wal.sync());
        fs.pause_at(1);
        assert!(poll_now(sync.as_mut()).is_pending());
        let mut close = pin!(wal.close());
        assert!(poll_now(close.as_mut()).is_pending());
        sync.await.unwrap();
        close.await.unwrap();
        assert_eq!(wal.last_offset(), 59);
    });
}

#[test]
fn test_wal_syncs_one_at_a_time() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        wal.append_async(&entry(0, "A"), None).await.unwrap();
        let mut first = pin!(wal.sync());
        fs.pause_at(1);
        assert!(poll_now(first.as_mut()).is_pending());
        wal.append_async(&entry(1, "B"), None).await.unwrap();
        let mut second = pin!(wal.sync());
        assert!(poll_now(second.as_mut()).is_pending());
        first.await.unwrap();
        assert_eq!(wal.last_offset(), 0);
        second.await.unwrap();
        assert_eq!(wal.last_offset(), 1);
    });
}

#[test]
fn test_wal_open_fails_when_directory_cannot_be_listed() {
    simulate(async |fs, runtime| {
        for n in [1, 2] {
            fs.fail_at(n);
            let err = Wal::open(
                fs.clone(),
                runtime.clone(),
                Path::new(DIR),
                OPTIONS,
                None,
                &[],
            )
            .await
            .unwrap_err();
            fs.stop_failing();
            assert!(
                err.to_string()
                    .starts_with("failed to list files in wal directory"),
                "{err}"
            );
        }
    });
}

#[test]
fn test_wal_open_fails_on_malformed_segment_name() {
    simulate(async |fs, runtime| {
        create_file(
            &fs,
            &Path::new(DIR).join(format!("segment{}", Codec::V2.txn_extension())),
            &[],
        )
        .await;
        let err = Wal::open(
            fs.clone(),
            runtime.clone(),
            Path::new(DIR),
            OPTIONS,
            None,
            &[],
        )
        .await
        .unwrap_err();
        assert!(matches!(err, WalError::InvalidSegmentName { .. }), "{err}");
    });
}

#[test]
fn test_wal_open_fails_when_preceding_segment_is_corrupted() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, SMALL).await;
        append_entries(&wal, 0..20, "v").await;
        wal.close().await.unwrap();
        let segments = list_segments(&fs, Path::new(DIR)).await.unwrap();
        let preceding = segments[segments.len() - 2];
        let last = preceding_last(&segments);
        corrupt(&fs, &txn_path(preceding), format!("v-{last}").as_bytes()).await;

        let err = Wal::open(
            fs.clone(),
            runtime.clone(),
            Path::new(DIR),
            SMALL,
            None,
            &[],
        )
        .await
        .unwrap_err();
        assert!(matches!(err, WalError::Record { .. }), "{err}");
    });
}

#[test]
fn test_wal_open_fails_when_trailing_segment_cannot_be_discarded() {
    simulate(async |fs, runtime| {
        let segments = write_with_lost_preceding(&fs, &runtime).await;
        let trailing = segments[segments.len() - 1];
        let faulty = FaultFs::new(
            fs.clone(),
            txn_path(trailing).to_str().unwrap(),
            Fault::Remove,
        );
        let err = Wal::open(faulty, runtime.clone(), Path::new(DIR), SMALL, None, &[])
            .await
            .unwrap_err();
        assert!(err.to_string().contains(INJECTED), "{err}");
        assert!(
            list_segments(&fs, Path::new(DIR))
                .await
                .unwrap()
                .contains(&trailing)
        );
    });
}

#[test]
fn test_wal_open_fails_when_trailing_segment_cannot_be_statted() {
    simulate(async |fs, runtime| {
        let segments = write_with_lost_preceding(&fs, &runtime).await;
        let preceding = segments[segments.len() - 2];
        let faulty = FaultFs::new(
            fs.clone(),
            txn_path(preceding).to_str().unwrap(),
            Fault::Len,
        );
        let err = Wal::open(faulty, runtime.clone(), Path::new(DIR), SMALL, None, &[])
            .await
            .unwrap_err();
        assert!(err.to_string().contains(INJECTED), "{err}");
    });
}

#[test]
fn test_wal_open_fails_on_filesystem_errors() {
    for n in 1.. {
        let opened = simulate(async |fs, runtime| {
            let segments = write_with_lost_preceding(&fs, &runtime).await;
            fs.fail_at(n);
            let opened = Wal::open(
                fs.clone(),
                runtime.clone(),
                Path::new(DIR),
                SMALL,
                None,
                &[],
            )
            .await;
            fs.stop_failing();
            let Ok(wal) = opened else {
                return false;
            };
            assert_eq!(wal.last_offset(), segments[segments.len() - 2] - 1);
            true
        });
        if opened {
            break;
        }
    }
}

#[test]
fn test_wal_append_rejects_negative_offset() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        let err = wal.append_async(&entry(-1, "v"), None).await.unwrap_err();
        assert!(matches!(err, WalError::InvalidOffset { offset: -1 }));
        assert_eq!(err.to_string(), "invalid next offset. -1 should be > 0");
        assert_eq!(wal.last_offset(), INVALID_OFFSET);
    });
}

#[test]
fn test_wal_append_rejects_empty_entry() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        let err = wal
            .append_async(&LogEntry::default(), None)
            .await
            .unwrap_err();
        assert!(matches!(err, WalError::EmptyPayload), "{err}");
        assert_eq!(wal.last_offset(), INVALID_OFFSET);
    });
}

#[test]
fn test_wal_append_rejects_entry_larger_than_segment() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, SMALL).await;
        wal.append(&entry(0, "v")).await.unwrap();
        let err = wal.append(&entry(1, &"v".repeat(256))).await.unwrap_err();
        assert!(matches!(err, WalError::SegmentFull { .. }), "{err}");
        assert_eq!(wal.last_offset(), 0);
    });
}

#[test]
fn test_wal_append_fails_when_cleared_segment_cannot_be_deleted() {
    simulate(async |fs, runtime| {
        let faulty = FaultFs::new(fs.clone(), txn_path(0).to_str().unwrap(), Fault::Remove);
        let wal = Wal::open(faulty, runtime.clone(), Path::new(DIR), SMALL, None, &[])
            .await
            .unwrap();
        let err = wal.append(&entry(5, "v")).await.unwrap_err();
        assert!(err.to_string().contains(INJECTED), "{err}");
        assert_eq!(wal.last_offset(), INVALID_OFFSET);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_append_retries_segment_that_cannot_be_opened() {
    for n in 1.. {
        let appended = simulate(async |fs, runtime| {
            let wal = open(&fs, &runtime, SMALL).await;
            fs.fail_at(n);
            let appended = wal.append_async(&entry(5, "v"), None).await;
            fs.stop_failing();
            if appended.is_err() {
                assert_eq!(wal.last_offset(), INVALID_OFFSET);
                wal.append_async(&entry(5, "v"), None).await.unwrap();
            }
            assert_eq!(value(&wal, 5).await, "v");
            appended.is_ok()
        });
        if appended {
            break;
        }
    }
}

#[test]
fn test_wal_append_fails_when_rolled_segment_cannot_be_closed() {
    simulate(async |fs, runtime| {
        let faulty = FaultFs::new(fs.clone(), txn_path(0).to_str().unwrap(), Fault::Close);
        let wal = Wal::open(faulty, runtime.clone(), Path::new(DIR), SMALL, None, &[])
            .await
            .unwrap();
        let mut offset = 0;
        let err = loop {
            if let Err(e) = wal.append_async(&entry(offset, "v"), None).await {
                break e;
            }
            offset += 1;
        };
        assert!(err.to_string().contains(INJECTED), "{err}");
        wal.append_async(&entry(offset, "v"), None).await.unwrap();
        assert_eq!(
            values(&wal, 0..offset + 1).await,
            vec!["v"; offset as usize + 1]
        );
    });
}

#[test]
fn test_wal_rollover_failure_is_retried() {
    for options in [OPTIONS, NO_SYNC] {
        for n in 1.. {
            let rolled = simulate(async |fs, runtime| {
                let wal = open(&fs, &runtime, options).await;
                let offset = fill_segment(&wal).await;
                fs.fail_at(n);
                let appended = wal.append_async(&entry(offset, PAYLOAD), None).await;
                fs.stop_failing();
                if appended.is_err() {
                    assert_eq!(wal.last_offset(), offset - 1);
                    wal.append_async(&entry(offset, PAYLOAD), None)
                        .await
                        .unwrap();
                }
                wal.sync().await.unwrap();
                assert_eq!(wal.last_offset(), offset);
                assert_eq!(
                    values(&wal, 0..offset + 1).await,
                    expected_entries(0..offset + 1)
                );
                wal.close().await.unwrap();

                let wal = open(&fs, &runtime, options).await;
                assert_eq!(wal.last_offset(), offset);
                appended.is_ok()
            });
            if rolled {
                break;
            }
        }
    }
}

#[test]
fn test_wal_recovers_segment_that_failed_to_be_created() {
    for options in [OPTIONS, NO_SYNC] {
        for n in 1.. {
            let rolled = simulate(async |fs, runtime| {
                let wal = open(&fs, &runtime, options).await;
                let offset = fill_segment(&wal).await;
                fs.fail_at(n);
                let appended = wal.append_async(&entry(offset, PAYLOAD), None).await;
                fs.stop_failing();
                if appended.is_ok() {
                    return true;
                }
                let _ = wal.close().await;
                let wal = open(&fs, &runtime, options).await;
                assert_eq!(wal.last_offset(), offset - 1);
                wal.append(&entry(offset, PAYLOAD)).await.unwrap();
                assert_eq!(
                    values(&wal, 0..offset + 1).await,
                    expected_entries(0..offset + 1)
                );
                false
            });
            if rolled {
                break;
            }
        }
    }
}

#[test]
fn test_wal_append_async_with_previous_crc_rejects_wrong_offset() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        wal.append(&entry(0, "v")).await.unwrap();
        let err = wal.append_async(&entry(5, "v"), Some(1)).await.unwrap_err();
        assert!(matches!(
            err,
            WalError::InvalidNextOffset {
                offset: 5,
                expected: 1
            }
        ));
        assert_eq!(wal.last_offset(), 0);
    });
}

#[test]
fn test_wal_truncate_below_all_segments_fails_on_filesystem_errors() {
    for n in 1.. {
        let truncated = simulate(async |fs, runtime| {
            let wal = open(&fs, &runtime, SMALL).await;
            wal.clear().await.unwrap();
            append_entries(&wal, 100..120, "v").await;
            fs.fail_at(n);
            let truncated = wal.truncate(50).await;
            fs.stop_failing();
            let _ = wal.close().await;
            truncated.is_ok()
        });
        if truncated {
            break;
        }
    }
}

#[test]
fn test_wal_truncate_fails_when_discarded_segment_cannot_be_closed() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, SMALL).await;
        append_entries(&wal, 0..30, "v").await;
        wal.close().await.unwrap();
        let segments = list_segments(&fs, Path::new(DIR)).await.unwrap();
        let discarded = segments[segments.len() - 2];
        let faulty = FaultFs::new(
            fs.clone(),
            txn_path(discarded).to_str().unwrap(),
            Fault::Close,
        );
        let wal = Wal::open(faulty, runtime.clone(), Path::new(DIR), SMALL, None, &[])
            .await
            .unwrap();
        let err = wal.truncate(0).await.unwrap_err();
        assert!(err.to_string().contains(INJECTED), "{err}");
        assert!(
            !list_segments(&fs, Path::new(DIR))
                .await
                .unwrap()
                .contains(&discarded)
        );
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_sync_failure_is_retried() {
    for n in 1.. {
        let synced = simulate(async |fs, runtime| {
            let wal = open(&fs, &runtime, OPTIONS).await;
            append_rolled_over(&wal).await;
            fs.fail_at(n);
            let synced = wal.sync().await;
            fs.stop_failing();
            if synced.is_err() {
                assert!(wal.last_offset() < 59);
                wal.sync().await.unwrap();
            }
            assert_eq!(wal.last_offset(), 59);
            fs.crash();
            let wal = open(&fs, &runtime, OPTIONS).await;
            assert_eq!(wal.last_offset(), 59);
            synced.is_ok()
        });
        if synced {
            break;
        }
    }
}

#[test]
fn test_wal_sync_off_failure_is_retried() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, NO_SYNC).await;
        wal.append_async(&entry(0, "A"), None).await.unwrap();
        fs.fail_at(1);
        let err = wal.sync().await.unwrap_err();
        fs.stop_failing();
        assert!(
            err.to_string().starts_with("failed to write segment file"),
            "{err}"
        );
        assert_eq!(wal.last_offset(), INVALID_OFFSET);
        wal.sync().await.unwrap();
        assert_eq!(wal.last_offset(), 0);
    });
}

/// A sync that fails records no latency: Go times the syncs that succeed.
#[test]
fn test_wal_sync_failure_records_no_latency() {
    simulate(async |fs, runtime| {
        let labels = labels_for_shard("wal-sync-failure", 1);
        let path = Path::new(DIR);
        let wal = Wal::open(fs.clone(), runtime.clone(), path, NO_SYNC, None, &labels)
            .await
            .unwrap();
        let syncs = || {
            wal_metric(
                "oxia_server_wal_sync_latency_seconds_count",
                "wal-sync-failure",
            )
        };
        wal.append_async(&entry(0, "A"), None).await.unwrap();
        fs.fail_at(1);
        wal.sync().await.unwrap_err();
        fs.stop_failing();
        assert_eq!(syncs(), Some(0.0));
        wal.sync().await.unwrap();
        assert_eq!(syncs(), Some(1.0));
    });
}

#[test]
fn test_wal_read_returns_undecodable_payload() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, SMALL).await;
        wal.append(&entry(0, "v")).await.unwrap();
        wal.close().await.unwrap();
        let segment = ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, 128, 0, None)
            .await
            .unwrap();
        segment.append(1, &[0xff]).unwrap();
        segment.close().await.unwrap();

        let wal = open(&fs, &runtime, SMALL).await;
        assert_eq!(wal.last_offset(), 1);
        assert_eq!(value(&wal, 0).await, "v");
        let mut buf = Vec::new();
        let record = wal.read(1, &mut buf).await.unwrap();
        assert!(LogEntry::decode_from_slice(record.payload).is_err());
    });
}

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

#[test]
fn test_wal_read_serves_recent_entries_from_memory() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, SMALL).await;
        append_entries(&wal, 0..20, "v").await;
        fs.remove(&txn_path(0)).await.unwrap();
        assert_eq!(value(&wal, 0).await, "v-0");
        forget_recent(&wal);
        let err = wal.read(0, &mut Vec::new()).await.unwrap_err();
        assert!(matches!(err, WalError::Io { .. }), "{err}");
    });
}

#[test]
fn test_wal_recent_entries_match_the_segments() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..100, PAYLOAD).await;
        let from_memory = (crcs(&wal, 0..100).await, values(&wal, 0..100).await);
        forget_recent(&wal);
        let from_files = (crcs(&wal, 0..100).await, values(&wal, 0..100).await);
        assert_eq!(from_memory, from_files);
    });
}

#[test]
fn test_wal_read_fails_when_segment_file_is_missing() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, SMALL).await;
        append_entries(&wal, 0..20, "v").await;
        forget_recent(&wal);
        fs.remove(&txn_path(0)).await.unwrap();
        let err = wal.read(0, &mut Vec::new()).await.unwrap_err();
        assert!(matches!(err, WalError::Io { .. }), "{err}");
        assert_eq!(value(&wal, 19).await, "v-19");
    });
}

#[test]
fn test_wal_read_reports_release_failure() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_rolled_over(&wal).await;
        forget_recent(&wal);
        let mut buf = Vec::new();
        let mut read = pin!(wal.read(0, &mut buf));
        fs.pause_at(1);
        assert!(poll_now(read.as_mut()).is_pending());
        wal.sync().await.unwrap();
        fs.fail_at(2);
        let err = read.await.unwrap_err();
        fs.stop_failing();
        assert!(err.to_string().contains("index"), "{err}");
    });
}

#[test]
fn test_wal_truncate_rejects_offset_past_last_entry() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        append_entries(&wal, 0..10, "v").await;
        let err = wal.truncate(20).await.unwrap_err();
        assert!(
            matches!(err, WalError::OffsetOutOfRange { offset: 20, .. }),
            "{err}"
        );
        assert_eq!(wal.last_offset(), 9);
    });
}

#[test]
fn test_wal_truncate_fails_when_segment_file_is_missing() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, SMALL).await;
        append_entries(&wal, 0..20, "v").await;
        let segments = list_segments(&fs, Path::new(DIR)).await.unwrap();
        let highest_read_only = segments[segments.len() - 2];
        fs.remove(&txn_path(highest_read_only)).await.unwrap();
        let err = wal.truncate(highest_read_only).await.unwrap_err();
        assert!(matches!(err, WalError::Io { .. }), "{err}");
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_truncate_fails_when_current_segment_cannot_be_deleted() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, SMALL).await;
        append_entries(&wal, 0..20, "v").await;
        let current = wal.current().unwrap().base_offset();
        wal.close().await.unwrap();
        let faulty = FaultFs::new(
            fs.clone(),
            txn_path(current).to_str().unwrap(),
            Fault::Remove,
        );
        let wal = Wal::open(faulty, runtime.clone(), Path::new(DIR), SMALL, None, &[])
            .await
            .unwrap();
        let err = wal.truncate(0).await.unwrap_err();
        assert!(err.to_string().contains(INJECTED), "{err}");
        assert!(
            list_segments(&fs, Path::new(DIR))
                .await
                .unwrap()
                .contains(&current)
        );
        assert!(matches!(
            wal.append(&entry(20, "v")).await,
            Err(WalError::Closed)
        ));
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_truncate_fails_on_filesystem_errors() {
    for truncate_from_end in [1, 2, 3] {
        for n in 1.. {
            let truncated = simulate(async |fs, runtime| {
                let wal = open(&fs, &runtime, SMALL).await;
                append_entries(&wal, 0..30, "v").await;
                let segments = list_segments(&fs, Path::new(DIR)).await.unwrap();
                let target = segments[segments.len() - truncate_from_end];
                fs.fail_at(n);
                let truncated = wal.truncate(target).await;
                fs.stop_failing();
                let _ = wal.close().await;
                if truncated.is_err() {
                    return false;
                }
                let wal = open(&fs, &runtime, SMALL).await;
                assert_eq!(wal.last_offset(), target);
                assert_eq!(
                    values(&wal, 0..target + 1).await,
                    expected(0..target + 1, "v")
                );
                true
            });
            if truncated {
                break;
            }
        }
    }
}

#[test]
fn test_wal_truncate_with_pending_segments_fails_on_filesystem_errors() {
    for n in 1.. {
        let truncated = simulate(async |fs, runtime| {
            let wal = open(&fs, &runtime, OPTIONS).await;
            append_rolled_over(&wal).await;
            fs.fail_at(n);
            let truncated = wal.truncate(0).await;
            fs.stop_failing();
            let _ = wal.close().await;
            truncated.is_ok()
        });
        if truncated {
            break;
        }
    }
}

#[test]
fn test_wal_clear_fails_on_filesystem_errors() {
    for n in 1.. {
        let cleared = simulate(async |fs, runtime| {
            let wal = open(&fs, &runtime, OPTIONS).await;
            append_rolled_over(&wal).await;
            fs.fail_at(n);
            let cleared = wal.clear().await;
            fs.stop_failing();
            if cleared.is_err() {
                let _ = wal.close().await;
                return false;
            }
            assert_eq!(wal.last_offset(), INVALID_OFFSET);
            append_entries(&wal, 0..3, "v").await;
            true
        });
        if cleared {
            break;
        }
    }
}

#[test]
fn test_wal_clear_after_failure_restarts() {
    for n in 1.. {
        let left_without_segment = simulate(async |fs, runtime| {
            let wal = open(&fs, &runtime, OPTIONS).await;
            append_entries(&wal, 0..3, "v").await;
            fs.fail_at(n);
            let cleared = wal.clear().await;
            fs.stop_failing();
            assert!(
                cleared.is_err(),
                "no failure left the log without a segment"
            );
            if wal.state.borrow().current.is_some() {
                return false;
            }
            assert!(matches!(
                wal.read(0, &mut Vec::new()).await,
                Err(WalError::SegmentNotFound { offset: 0 })
            ));
            wal.sync().await.unwrap();
            assert!(matches!(
                wal.append(&entry(3, "v-3")).await,
                Err(WalError::Closed)
            ));
            wal.clear().await.unwrap();
            wal.append(&entry(7, "v-7")).await.unwrap();
            assert_eq!(wal.first_offset(), 7);
            assert_eq!(value(&wal, 7).await, "v-7");
            true
        });
        if left_without_segment {
            break;
        }
    }
}

#[test]
fn test_wal_delete_fails_when_segment_cannot_be_closed() {
    simulate(async |fs, runtime| {
        let faulty = FaultFs::new(fs.clone(), txn_path(0).to_str().unwrap(), Fault::Close);
        let wal = Wal::open(faulty, runtime.clone(), Path::new(DIR), SMALL, None, &[])
            .await
            .unwrap();
        append_entries(&wal, 0..3, "v").await;
        let err = wal.delete().await.unwrap_err();
        assert!(err.to_string().contains(INJECTED), "{err}");
        assert!(!list_segments(&fs, Path::new(DIR)).await.unwrap().is_empty());
    });
}

#[test]
fn test_wal_delete_fails_on_filesystem_errors() {
    for n in 1.. {
        let deleted = simulate(async |fs, runtime| {
            let wal = open(&fs, &runtime, OPTIONS).await;
            append_entries(&wal, 0..3, "v").await;
            wal.close().await.unwrap();
            let wal = open(&fs, &runtime, OPTIONS).await;
            fs.fail_at(n);
            let deleted = wal.delete().await;
            fs.stop_failing();
            deleted.is_ok()
        });
        if deleted {
            break;
        }
    }
}

#[test]
fn test_wal_close_fails_on_filesystem_errors() {
    for n in 1.. {
        let closed = simulate(async |fs, runtime| {
            let wal = open(&fs, &runtime, OPTIONS).await;
            append_rolled_over(&wal).await;
            fs.fail_at(n);
            let closed = wal.close().await;
            fs.stop_failing();
            assert!(wal.close().await.is_ok());
            closed.is_ok()
        });
        if closed {
            break;
        }
    }
}

#[test]
fn test_wal_fails_when_closed() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        wal.append(&entry(0, "v")).await.unwrap();
        wal.close().await.unwrap();
        wal.close().await.unwrap();
        let err = wal.append_async(&entry(1, "v"), Some(1)).await.unwrap_err();
        assert!(matches!(err, WalError::Closed));
        assert_eq!(err.to_string(), "the wal is closed");
        assert!(matches!(wal.sync().await, Err(WalError::Closed)));
        assert!(matches!(
            wal.read(0, &mut Vec::new()).await,
            Err(WalError::Closed)
        ));
        assert!(matches!(wal.truncate(0).await, Err(WalError::Closed)));
        assert!(matches!(wal.clear().await, Err(WalError::Closed)));
        assert!(matches!(
            wal.truncate(INVALID_OFFSET).await,
            Err(WalError::Closed)
        ));
        assert_eq!(wal.last_offset(), 0);
    });
}

#[test]
fn test_wal_max_entry_size() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, SMALL).await;
        let entry_of_size = |offset, size| {
            let mut entry = entry(offset, "");
            while (entry.encoded_len() as usize) < size {
                entry.value.push(b'v');
            }
            assert_eq!(entry.encoded_len() as usize, size);
            entry
        };
        wal.append(&entry(0, "v")).await.unwrap();
        wal.append(&entry_of_size(1, wal.max_entry_size()))
            .await
            .unwrap();
        wal.append(&entry_of_size(2, wal.max_entry_size()))
            .await
            .unwrap();
        let err = wal
            .append(&entry_of_size(3, wal.max_entry_size() + 1))
            .await
            .unwrap_err();
        assert!(matches!(err, WalError::SegmentFull { .. }), "{err}");
        assert_eq!(wal.last_offset(), 2);
    });
}

#[test]
fn test_wal_debug() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, OPTIONS).await;
        wal.append_async(&entry(0, "v"), None).await.unwrap();
        assert_eq!(
            format!("{wal:?}"),
            r#"Wal { path: "wal", first_offset: 0, last_appended: 0, last_synced: -1, closed: false }"#
        );
    });
}

#[test]
fn test_wal_records_its_metrics() {
    simulate(async |fs, runtime| {
        let labels = labels_for_shard("wal-metrics", 1);
        let wal = Wal::open(
            fs.clone(),
            runtime.clone(),
            Path::new(DIR),
            OPTIONS,
            None,
            &labels,
        )
        .await
        .unwrap();
        let mut appended = 0;
        for (i, value) in ["A", "B", "C"].into_iter().enumerate() {
            let entry = entry(i as i64, value);
            appended += entry.encoded_len();
            wal.append(&entry).await.unwrap();
        }
        wal.append(&entry(88, "E")).await.unwrap_err();
        let mut buf = Vec::new();
        for offset in 0..3 {
            wal.read(offset, &mut buf).await.unwrap();
        }
        let generation = wal.generation();
        wal.trim(1, generation, async || Ok(())).await.unwrap();

        let value = |name| wal_metric(name, "wal-metrics");
        assert_eq!(
            value("oxia_server_wal_append_bytes_total"),
            Some(appended as f64)
        );
        assert_eq!(
            value("oxia_server_wal_append_latency_seconds_count"),
            Some(4.0)
        );
        assert_eq!(
            value("oxia_server_wal_sync_latency_seconds_count"),
            Some(3.0)
        );
        assert_eq!(
            value("oxia_server_wal_read_latency_seconds_count"),
            Some(3.0)
        );
        assert_eq!(
            value("oxia_server_wal_read_bytes_total"),
            Some(appended as f64)
        );
        assert_eq!(value("oxia_server_wal_trim_count_total"), Some(1.0));
        assert_eq!(value("oxia_server_wal_write_errors_count_total"), Some(1.0));
        assert_eq!(value("oxia_server_wal_read_errors_count_total"), Some(0.0));
        assert_eq!(value("oxia_server_wal_entries_count"), Some(1.0));

        wal.close().await.unwrap();
        assert_eq!(value("oxia_server_wal_entries_count"), None);
    });
}

#[test]
fn test_wal_recovery_failure_unregisters_gauge() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, SMALL).await;
        append_entries(&wal, 0..20, "v").await;
        wal.close().await.unwrap();
        let segments = list_segments(&fs, Path::new(DIR)).await.unwrap();
        let preceding = segments[segments.len() - 2];
        let last = preceding_last(&segments);
        corrupt(&fs, &txn_path(preceding), format!("v-{last}").as_bytes()).await;

        let labels = labels_for_shard("wal-recovery-failure", 1);
        let opened = Wal::open(
            fs.clone(),
            runtime.clone(),
            Path::new(DIR),
            SMALL,
            None,
            &labels,
        );
        opened.await.unwrap_err();

        let entries = wal_metric("oxia_server_wal_entries_count", "wal-recovery-failure");
        assert_eq!(entries, None);
    });
}

#[test]
fn test_wal_read_latency_recorded_once_per_entry() {
    simulate(async |fs, runtime| {
        let labels = labels_for_shard("wal-read-latency", 1);
        let wal = Wal::open(
            fs.clone(),
            runtime.clone(),
            Path::new(DIR),
            OPTIONS,
            None,
            &labels,
        )
        .await
        .unwrap();
        for (i, value) in ["A", "B", "C"].into_iter().enumerate() {
            wal.append(&entry(i as i64, value)).await.unwrap();
        }
        let count = || {
            let name = "oxia_server_wal_read_latency_seconds_count";
            wal_metric(name, "wal-read-latency").unwrap()
        };
        let mut buf = Vec::new();

        let before = count();
        let mut reader = wal.reader(INVALID_OFFSET).unwrap();
        while reader.has_next() {
            reader.read_next(&mut buf).await.unwrap();
        }
        assert_eq!(count() - before, 3.0);

        let before = count();
        let mut reader = wal.reverse_reader();
        while reader.has_next() {
            reader.read_next(&mut buf).await.unwrap();
        }
        assert_eq!(count() - before, 3.0);
        wal.close().await.unwrap();
    });
}

pub(crate) fn simulate<T>(test: impl AsyncFnOnce(SimFs, Runtime) -> T) -> T {
    let simulation = Simulation::new(1);
    let runtime = simulation.runtime();
    simulation.block_on(test(SimFs::new(), runtime))
}

pub(crate) async fn open(fs: &SimFs, runtime: &Runtime, options: Options) -> Wal<SimFs> {
    Wal::open(
        fs.clone(),
        runtime.clone(),
        Path::new(DIR),
        options,
        None,
        &[],
    )
    .await
    .unwrap()
}

pub(crate) fn entry(offset: i64, value: &str) -> LogEntry {
    LogEntry {
        term: 1,
        offset,
        value: value.as_bytes().to_vec(),
        ..Default::default()
    }
}

pub(crate) async fn append_entries<F: Fs>(wal: &Wal<F>, offsets: Range<i64>, payload: &str) {
    for i in offsets {
        wal.append(&entry(i, &format!("{payload}-{i}")))
            .await
            .unwrap();
    }
}

async fn append_rolled_over(wal: &Wal<SimFs>) {
    append_entries(wal, 0..30, PAYLOAD).await;
    for i in 30..60 {
        wal.append_async(&entry(i, &format!("{PAYLOAD}-{i}")), None)
            .await
            .unwrap();
    }
    assert_eq!(wal.state.borrow().pending_close.len(), 1);
}

pub(crate) fn expected(offsets: Range<i64>, payload: &str) -> Vec<String> {
    offsets.map(|i| format!("{payload}-{i}")).collect()
}

async fn value<F: Fs>(wal: &Wal<F>, offset: i64) -> String {
    let mut buf = Vec::new();
    let record = wal.read(offset, &mut buf).await.unwrap();
    let entry = LogEntry::decode_from_slice(record.payload).unwrap();
    assert_eq!(entry.offset, offset);
    String::from_utf8(entry.value).unwrap()
}

async fn read_forward<F: Fs>(wal: &Wal<F>, after: i64) -> Vec<String> {
    read_all(wal.reader(after).unwrap()).await
}

async fn read_backward<F: Fs>(wal: &Wal<F>) -> Vec<String> {
    read_all(wal.reverse_reader()).await
}

async fn read_all<F: Fs>(mut reader: crate::Reader<'_, F>) -> Vec<String> {
    let mut values = Vec::new();
    let mut buf = Vec::new();
    while reader.has_next() {
        let record = reader.read_next(&mut buf).await.unwrap();
        let entry = LogEntry::decode_from_slice(record.payload).unwrap();
        values.push(String::from_utf8(entry.value).unwrap());
    }
    values
}

pub(crate) fn forget_recent<F: Fs>(wal: &Wal<F>) {
    wal.state.borrow_mut().recent.clear();
}

async fn values<F: Fs>(wal: &Wal<F>, offsets: Range<i64>) -> Vec<String> {
    let mut values = Vec::new();
    for offset in offsets {
        values.push(value(wal, offset).await);
    }
    values
}

async fn crcs<F: Fs>(wal: &Wal<F>, offsets: Range<i64>) -> Vec<(u32, u32)> {
    let mut crcs = Vec::new();
    let mut buf = Vec::new();
    for offset in offsets {
        let record = wal.read(offset, &mut buf).await.unwrap();
        crcs.push((record.previous_crc, record.payload_crc));
    }
    crcs
}

async fn crcs_chain<F: Fs>(wal: &Wal<F>, offsets: Range<i64>) {
    let crcs = crcs(wal, offsets).await;
    for pair in crcs.windows(2) {
        assert_eq!(pair[0].1, pair[1].0);
    }
}

pub(crate) fn txn_path(base_offset: i64) -> PathBuf {
    Path::new(DIR).join(format!("{base_offset}{}", Codec::V2.txn_extension()))
}

fn idx_path(base_offset: i64) -> PathBuf {
    Path::new(DIR).join(format!("{base_offset}{}", Codec::V2.idx_extension()))
}

async fn file_names(fs: &SimFs, dir: &Path) -> Vec<String> {
    fs.list(dir)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.name.to_str().unwrap().to_owned())
        .collect()
}

async fn lose_content(fs: &SimFs, base_offset: i64) {
    let len = file_bytes(fs, &txn_path(base_offset)).await.len();
    create_file(fs, &txn_path(base_offset), &vec![0; len]).await;
    let _ = fs.remove(&idx_path(base_offset)).await;
}

async fn corrupt(fs: &SimFs, path: &Path, payload: &[u8]) {
    let bytes = file_bytes(fs, path).await;
    let position = bytes
        .windows(payload.len())
        .position(|window| window == payload)
        .unwrap();
    let disk = fs.open(path, Access::ReadWrite).await.unwrap();
    let flipped = vec![bytes[position] ^ 0xff];
    let (written, _) = disk
        .write(WriteBuf::new(flipped), position as u64, ())
        .await;
    written.unwrap();
    disk.sync(()).await.unwrap();
    disk.close().await.unwrap();
}

fn preceding_last(segments: &[i64]) -> i64 {
    segments[segments.len() - 1] - 1
}

async fn write_with_lost_preceding(fs: &SimFs, runtime: &Runtime) -> Vec<i64> {
    let wal = open(fs, runtime, SMALL).await;
    append_entries(&wal, 0..30, "v").await;
    wal.close().await.unwrap();
    let segments = list_segments(fs, Path::new(DIR)).await.unwrap();
    assert!(segments.len() >= 3);
    lose_content(fs, segments[segments.len() - 2]).await;
    segments
}

fn expected_entries(offsets: Range<i64>) -> Vec<String> {
    offsets.map(|_| PAYLOAD.to_owned()).collect()
}

fn poll_now<F: Future>(future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

async fn fill_segment(wal: &Wal<SimFs>) -> i64 {
    let mut offset = wal.state.borrow().last_appended + 1;
    let len = entry(offset, PAYLOAD).encoded_len() as usize;
    while wal.current().unwrap().has_space(len) {
        wal.append(&entry(offset, PAYLOAD)).await.unwrap();
        offset += 1;
    }
    offset
}

#[test]
fn test_wal_on_file_fs() {
    let dir = TempDir::new("log");
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let open = async || {
            Wal::open(FileFs, Runtime::compio(), &dir.0, OPTIONS, None, &[])
                .await
                .unwrap()
        };
        let wal = open().await;
        for i in 0..300 {
            let entry = entry(i, &format!("{PAYLOAD}-{i}"));
            if i % 10 == 9 {
                wal.append(&entry).await.unwrap();
            } else {
                wal.append_async(&entry, None).await.unwrap();
            }
        }
        assert_eq!(wal.last_offset(), 299);
        assert_eq!(values(&wal, 0..300).await, expected(0..300, PAYLOAD));
        assert_eq!(wal.truncate(100).await.unwrap(), 100);
        append_entries(&wal, 101..120, "term-2").await;
        wal.close().await.unwrap();

        let wal = open().await;
        assert_eq!(wal.first_offset(), 0);
        assert_eq!(wal.last_offset(), 119);
        let mut values_after = expected(0..101, PAYLOAD);
        values_after.extend(expected(101..120, "term-2"));
        assert_eq!(values(&wal, 0..120).await, values_after);
        crcs_chain(&wal, 0..120).await;
        wal.delete().await.unwrap();
        assert_eq!(std::fs::read_dir(&dir.0).unwrap().count(), 0);
    });
}

#[test]
fn test_wal_golden_on_file_fs() {
    let dir = TempDir::new("golden");
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let (_, entries) = GO_LOGS[0];
        let options = Options {
            segment_size: GO_LOG_SEGMENT_SIZE as u32,
            sync_data: true,
        };
        let wal = Wal::open(FileFs, Runtime::compio(), &dir.0, options, None, &[])
            .await
            .unwrap();
        for offset in 0..entries {
            wal.append(&go_log_entry(offset)).await.unwrap();
        }
        wal.close().await.unwrap();

        let go = Path::new(GO_LOGS_DIR).join("shard-0");
        let mut names: Vec<_> = std::fs::read_dir(&go)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        names.sort();
        let mut written: Vec<_> = std::fs::read_dir(&dir.0)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        written.sort();
        assert_eq!(written, names);
        for name in names {
            assert_eq!(
                std::fs::read(dir.0.join(&name)).unwrap(),
                std::fs::read(go.join(&name)).unwrap(),
                "{name:?}"
            );
        }
    });
}

fn wal_metric(name: &str, namespace: &str) -> Option<f64> {
    let namespace = format!("oxia_namespace=\"{namespace}\"");
    metric::gather().lines().find_map(|line| {
        let (series, value) = line.rsplit_once(' ')?;
        let labels = series.strip_prefix(name)?.strip_prefix('{')?;
        labels.contains(&namespace).then(|| value.parse().unwrap())
    })
}

impl<F: Fs> Wal<F> {
    pub async fn hold_syncs(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.syncs.lock().await
    }
}
