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

use crate::log::tests::fixtures::*;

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

/// A clear that stops, as when its process is killed, leaves the first entries
/// of the log, without a gap, as a truncation does. Go's removes the files in
/// any order.
#[test]
fn test_wal_clear_that_stops_leaves_no_gap() {
    let mut left = Vec::new();
    for n in 1.. {
        let cleared = simulate(async |fs, runtime| {
            let wal = open(&fs, &runtime, SMALL).await;
            append_entries(&wal, 0..30, "v").await;
            fs.pause_at(n);
            let cleared = poll_now(pin!(wal.clear())).is_ready();
            drop(wal);

            let wal = open(&fs, &runtime, SMALL).await;
            let entries = read_forward(&wal, INVALID_OFFSET).await;
            assert_eq!(entries, expected(0..wal.last_offset() + 1, "v"), "{n}");
            left.push(entries.len());
            wal.close().await.unwrap();
            cleared
        });
        if cleared {
            break;
        }
    }
    left.dedup();
    assert!(left.is_sorted_by(|a, b| a > b), "{left:?}");
    assert_eq!((left[0], left.last()), (30, Some(&0)));
    assert!(left.len() > 3, "{left:?}");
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
