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

/// A write dropped as it rolls the segment over, at each operation, leaves
/// the entries of the segment readable, and in its file: the next sync writes
/// the segment out when the roll-over didn't. Not in the Go tests.
#[test]
fn test_wal_append_dropped_in_a_rollover_keeps_the_entries() {
    for options in [OPTIONS, NO_SYNC] {
        for n in 1.. {
            let dropped = simulate(async |fs, runtime| {
                let wal = open(&fs, &runtime, options).await;
                let offset = fill_segment_unsynced(&wal).await;
                let next = entry(offset, PAYLOAD);
                fs.pause_at(n);
                let dropped = {
                    let mut append = pin!(wal.append_async(&next, None));
                    poll_now(append.as_mut()).is_pending()
                };
                if dropped {
                    wal.append_async(&next, None).await.unwrap();
                }
                wal.sync().await.unwrap();
                assert!(wal.state.borrow().pending_close.is_empty());
                assert_eq!(wal.last_offset(), offset);
                forget_recent(&wal);
                let entries = expected_entries(0..offset + 1);
                assert_eq!(values(&wal, 0..offset + 1).await, entries);
                wal.close().await.unwrap();

                let wal = open(&fs, &runtime, options).await;
                assert_eq!(wal.last_offset(), offset);
                assert_eq!(values(&wal, 0..offset + 1).await, entries);
                dropped
            });
            if !dropped {
                break;
            }
        }
    }
}

/// Without syncs, a roll-over waits for the sync that writes the segment out,
/// and then writes out the entries appended since that sync began: the sync's
/// write doesn't hold them. Not in the Go tests.
#[test]
fn test_wal_rollover_during_a_sync_keeps_the_entries() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, NO_SYNC).await;
        wal.append_async(&entry(0, PAYLOAD), None).await.unwrap();
        let mut sync = pin!(wal.sync());
        fs.pause_at(1);
        assert!(poll_now(sync.as_mut()).is_pending());
        let offset = fill_segment_unsynced(&wal).await;
        let next = entry(offset, PAYLOAD);
        let mut append = pin!(wal.append_async(&next, None));
        // Its first operation, numbered as the sync's, yields once too
        assert!(poll_now(append.as_mut()).is_pending());
        assert!(poll_now(append.as_mut()).is_pending());
        sync.await.unwrap();
        append.await.unwrap();
        wal.sync().await.unwrap();
        assert_eq!(wal.last_offset(), offset);
        forget_recent(&wal);
        let entries = expected_entries(0..offset + 1);
        assert_eq!(values(&wal, 0..offset + 1).await, entries);
        wal.close().await.unwrap();

        let wal = open(&fs, &runtime, NO_SYNC).await;
        assert_eq!(wal.last_offset(), offset);
        assert_eq!(values(&wal, 0..offset + 1).await, entries);
    });
}

/// Without syncs, a roll-over closes the segments in a turn of the syncs: one
/// dropped as it waits for the turn leaves its segment pending, and the next
/// roll-over closes that segment before its own. Not in the Go tests.
#[test]
fn test_wal_rollover_without_sync_closes_the_segments_left_pending() {
    simulate(async |fs, runtime| {
        let wal = open(&fs, &runtime, NO_SYNC).await;
        let offset = fill_segment_unsynced(&wal).await;
        let next = entry(offset, PAYLOAD);
        let held = wal.hold_syncs().await;
        {
            let mut append = pin!(wal.append_async(&next, None));
            assert!(poll_now(append.as_mut()).is_pending());
        }
        drop(held);
        assert_eq!(wal.state.borrow().pending_close.len(), 1);

        wal.append_async(&next, None).await.unwrap();
        let last = fill_segment_unsynced(&wal).await;
        wal.append_async(&entry(last, PAYLOAD), None).await.unwrap();
        assert!(wal.state.borrow().pending_close.is_empty());
        wal.sync().await.unwrap();
        forget_recent(&wal);
        assert_eq!(
            values(&wal, 0..last + 1).await,
            expected_entries(0..last + 1)
        );
    });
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
