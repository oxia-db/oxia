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

use std::cell::Cell;
use std::ops::RangeInclusive;
use std::path::Path;

use oxia_runtime::Instant;
use roble::sim::SimFs;

use super::*;
use crate::wal::Options;
use crate::wal::log::tests::{forget_recent, open, simulate, txn_path};
use crate::wal::readonly_segments::list_segments;
use crate::wal::segment_config::tests::DIR;

// The entries are a second apart, and the clock moves by seconds: a trimming
// every few milliseconds then sees the clock the test set.
const SECOND: u64 = 1000;
pub(in crate::wal) const RETENTION: Duration = Duration::from_secs(2);
const CHECK_INTERVAL: Duration = Duration::from_millis(10);

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_trimmer_flushes_database_before_deleting_segments() {
    simulate(async |fs, runtime| {
        let wal = Rc::new(open(&fs, &runtime, segments_of(1024)).await);
        append(&wal, &runtime, 0..=99).await;
        let segments = segments(&fs).await;
        assert!(segments.len() >= 3);
        let second = segments[1];
        let provider = Provider::default();
        let trimmer = start(&wal, &provider, &runtime);

        // Trimming the first segment partially deletes none, and doesn't flush.
        set_clock(&runtime, (second + 1) as u64).await;
        assert_eq!(wal.first_offset(), second - 1);
        assert_eq!(provider.flushes.get(), 0);

        // Trimming past it deletes it once the flush succeeds.
        provider.fail_flush.set(true);
        set_clock(&runtime, (second + 2) as u64).await;
        assert!(provider.flushes.get() > 1);
        assert_eq!(wal.first_offset(), second - 1);
        assert!(self::segments(&fs).await.contains(&0));

        provider.fail_flush.set(false);
        runtime.sleep(CHECK_INTERVAL * 2).await;
        assert_eq!(wal.first_offset(), second);
        assert!(!self::segments(&fs).await.contains(&0));

        trimmer.close().await;
        wal.close().await.unwrap();
    });
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_trimmer() {
    simulate(async |fs, runtime| {
        let wal = Rc::new(open(&fs, &runtime, segments_of(10 * 1024)).await);
        append(&wal, &runtime, 0..=99).await;
        let provider = Provider::default();
        let trimmer = start(&wal, &provider, &runtime);

        set_clock(&runtime, 2).await;
        assert_eq!((wal.first_offset(), wal.last_offset()), (0, 99));
        set_clock(&runtime, 5).await;
        assert_eq!(wal.first_offset(), 3);
        set_clock(&runtime, 89).await;
        assert_eq!(wal.first_offset(), 87);

        trimmer.close().await;
        wal.close().await.unwrap();
    });
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_trimmer_trims_up_to_commit_offset() {
    simulate(async |fs, runtime| {
        let wal = Rc::new(open(&fs, &runtime, segments_of(128 * 1024)).await);
        let provider = Provider::default();
        provider.commit_offset.set(INVALID_OFFSET);
        let trimmer = start(&wal, &provider, &runtime);
        append(&wal, &runtime, 0..=99).await;

        set_clock(&runtime, 5).await;
        assert_eq!((wal.first_offset(), wal.last_offset()), (0, 99));
        provider.commit_offset.set(2);
        runtime.sleep(CHECK_INTERVAL * 2).await;
        assert_eq!(wal.first_offset(), 2);

        set_clock(&runtime, 89).await;
        assert_eq!((wal.first_offset(), wal.last_offset()), (2, 99));
        provider.commit_offset.set(100);
        runtime.sleep(CHECK_INTERVAL * 2).await;
        assert_eq!(wal.first_offset(), 87);

        trimmer.close().await;
        wal.close().await.unwrap();
    });
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_trimmer_close_stops_the_trimming() {
    simulate(async |fs, runtime| {
        let wal = Rc::new(open(&fs, &runtime, segments_of(1024)).await);
        let provider = Provider::default();
        let trimmer = start(&wal, &provider, &runtime);
        trimmer.close().await;

        append(&wal, &runtime, 0..=99).await;
        set_clock(&runtime, 50).await;
        assert_eq!(wal.first_offset(), 0);
        wal.close().await.unwrap();
    });
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_trimmer_logs_failure() {
    let logs = crate::wal::segment_config::tests::capture_logs(|| {
        simulate(async |fs, runtime| {
            let wal = Rc::new(open(&fs, &runtime, segments_of(1024)).await);
            append(&wal, &runtime, 0..=99).await;
            let provider = Provider::default();
            provider.fail_flush.set(true);
            let trimmer = start(&wal, &provider, &runtime);
            set_clock(&runtime, 50).await;
            trimmer.close().await;
            wal.close().await.unwrap();
        });
    });
    let logs = logs.join("\n");
    assert!(logs.contains("Failed to trim the wal"), "{logs}");
    assert!(logs.contains("failed to flush the database"), "{logs}");
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_trimming_dropped_entries() {
    enum Dropping {
        Clear,
        ClearWhileDeletingSegments,
        Truncate(i64),
    }
    for (dropping, next_offset, first_offset) in [
        (Dropping::Clear, 200, 200),
        (Dropping::ClearWhileDeletingSegments, 200, 200),
        (Dropping::Truncate(INVALID_OFFSET), 200, 200),
        (Dropping::Truncate(98), 99, 0),
    ] {
        simulate(async |fs, runtime| {
            let wal = Rc::new(open(&fs, &runtime, segments_of(1024)).await);
            append(&wal, &runtime, 0..=99).await;
            set_clock(&runtime, 101).await;

            // The trim offset 99 is computed on the entries before the drop.
            let generation = wal.generation();
            match dropping {
                Dropping::Clear => wal.clear().await.unwrap(),
                Dropping::Truncate(offset) => {
                    wal.truncate(offset).await.unwrap();
                }
                Dropping::ClearWhileDeletingSegments => {}
            }
            let clear = std::cell::RefCell::new(None);
            wal.trim(99, generation, async || {
                if let Dropping::ClearWhileDeletingSegments = dropping {
                    let wal = wal.clone();
                    *clear.borrow_mut() = Some(runtime.spawn(async move { wal.clear().await }));
                }
                Ok(())
            })
            .await
            .unwrap();
            if let Some(clear) = clear.take() {
                clear.await.unwrap();
            }

            append(&wal, &runtime, next_offset..=next_offset + 99).await;
            assert_eq!(wal.first_offset(), first_offset);

            // The log holds the entries from its first offset.
            if first_offset > 0 {
                let err = wal.reader(first_offset - 2).unwrap_err();
                assert!(matches!(err, WalError::Trimmed { .. }), "{err}");
            }
            let mut reader = wal.reader(first_offset - 1).unwrap();
            let mut buf = Vec::new();
            for offset in first_offset..=wal.last_offset() {
                let record = reader.read_next(&mut buf).await.unwrap();
                let entry = LogEntry::decode_from_slice(record.payload).unwrap();
                assert_eq!(entry.offset, offset);
            }

            // And the next trimming trims them.
            set_clock(&runtime, (next_offset + 52) as u64).await;
            trimming(&wal, &Provider::default(), &runtime)
                .trim()
                .await
                .unwrap();
            assert_eq!(wal.first_offset(), next_offset + 50);
            wal.close().await.unwrap();
        });
    }
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_trimming_skips_empty_wal() {
    simulate(async |fs, runtime| {
        let wal = Rc::new(open(&fs, &runtime, segments_of(128)).await);
        set_clock(&runtime, 1000).await;
        trimming(&wal, &Provider::default(), &runtime)
            .trim()
            .await
            .unwrap();
        assert_eq!(
            (wal.first_offset(), wal.last_offset()),
            (INVALID_OFFSET, INVALID_OFFSET)
        );
    });
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_trimming_deletes_last_read_only_segment_up_to_commit_offset() {
    simulate(async |fs, runtime| {
        let (wal, segments) = wal_with_expired_segments(&fs, &runtime).await;
        let current = *segments.last().unwrap();
        let provider = Provider::default();
        let trimming = trimming(&wal, &provider, &runtime);

        provider.commit_offset.set(current - 1);
        trimming.trim().await.unwrap();
        assert_eq!(wal.first_offset(), current - 1);
        assert_eq!(self::segments(&fs).await, segments[segments.len() - 2..]);

        provider.commit_offset.set(i64::MAX);
        trimming.trim().await.unwrap();
        assert_eq!(wal.first_offset(), 19);
        assert_eq!(self::segments(&fs).await, [current]);

        trimming.trim().await.unwrap();
        assert_eq!(wal.first_offset(), 19);
    });
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_trimming_fails_when_first_entry_is_unreadable() {
    simulate(async |fs, runtime| {
        let (wal, segments) = wal_with_expired_segments(&fs, &runtime).await;
        fs.remove(&txn_path(segments[0])).await.unwrap();

        let err = trimming(&wal, &Provider::default(), &runtime)
            .trim()
            .await
            .unwrap_err();
        assert!(matches!(err, WalError::Io { .. }), "{err}");
        assert_eq!(wal.first_offset(), 0);
    });
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_trimming_fails_when_binary_search_hits_unreadable_entry() {
    simulate(async |fs, runtime| {
        let (wal, segments) = wal_with_expired_segments(&fs, &runtime).await;
        // The first probe of the search over [0, 19].
        let holding = *segments.iter().rfind(|&&s| s <= 10).unwrap();
        assert_ne!(holding, segments[0]);
        assert_ne!(holding, *segments.last().unwrap());
        fs.remove(&txn_path(holding)).await.unwrap();

        let err = trimming(&wal, &Provider::default(), &runtime)
            .trim()
            .await
            .unwrap_err();
        assert!(matches!(err, WalError::Io { .. }), "{err}");
        assert_eq!(wal.first_offset(), 0);
    });
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_trimming_fails_when_binary_search_entry_is_trimmed() {
    simulate(async |fs, runtime| {
        let (wal, _) = wal_with_expired_segments(&fs, &runtime).await;
        wal.trim(10, wal.generation(), async || Ok(()))
            .await
            .unwrap();

        // Only the entries before 5 expired: the search probes 10, then 5,
        // which the log no longer holds.
        let cutoff = clock_ms(&runtime, 5) - i128::from(SECOND);
        let err = trimming(&wal, &Provider::default(), &runtime)
            .binary_search(0, 19, cutoff, &mut Vec::new())
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                WalError::Trimmed {
                    offset: 5,
                    first: 10
                }
            ),
            "{err}"
        );
        assert_eq!(wal.first_offset(), 10);
    });
}

#[test]
fn test_trimming_fails_on_undecodable_entry() {
    simulate(async |fs, runtime| {
        let wal = Rc::new(open(&fs, &runtime, segments_of(1024)).await);
        wal.close().await.unwrap();
        let segment =
            crate::wal::ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, 1024, 0, None)
                .await
                .unwrap();
        segment.append(0, &[0xff]).unwrap();
        segment.close().await.unwrap();
        wal.close().await.unwrap();
        let wal = Rc::new(open(&fs, &runtime, segments_of(1024)).await);

        let err = trimming(&wal, &Provider::default(), &runtime)
            .trim()
            .await
            .unwrap_err();
        assert!(matches!(err, WalError::Decode { offset: 0, .. }), "{err}");
    });
}

#[test]
fn test_trimmer_options_default() {
    assert_eq!(
        TrimmerOptions::default(),
        TrimmerOptions {
            retention: Duration::from_secs(3600),
            check_interval: Duration::from_secs(600),
        }
    );
}

#[test]
#[ignore = "compio-sim#16: quanta busy-waits on the virtual clock when a Db or WAL opens its latency histograms; needs compio-sim 0.3.0"]
fn test_trimmer_uses_default_check_interval_for_zero() {
    simulate(async |fs, runtime| {
        let wal = Rc::new(open(&fs, &runtime, segments_of(1024)).await);
        append(&wal, &runtime, 0..=99).await;
        let options = TrimmerOptions {
            retention: RETENTION,
            check_interval: Duration::ZERO,
        };
        let trimmer = Trimmer::start(wal.clone(), Provider::default(), runtime.clone(), options);

        set_clock(&runtime, DEFAULT_CHECK_INTERVAL.as_secs() - 1).await;
        assert_eq!(wal.first_offset(), 0);
        set_clock(&runtime, DEFAULT_CHECK_INTERVAL.as_secs()).await;
        assert_eq!(wal.first_offset(), 99);

        trimmer.close().await;
        wal.close().await.unwrap();
    });
}

#[test]
fn test_trimming_uses_default_retention_for_zero() {
    simulate(async |fs, runtime| {
        let wal = Rc::new(open(&fs, &runtime, segments_of(1024)).await);
        let trimming = Trimming::new(wal, Provider::default(), runtime, Duration::ZERO);
        assert_eq!(trimming.retention, DEFAULT_RETENTION);
    });
}

#[derive(Clone)]
pub(in crate::wal) struct Provider {
    pub(in crate::wal) commit_offset: Rc<Cell<i64>>,
    pub(in crate::wal) flushes: Rc<Cell<u32>>,
    pub(in crate::wal) fail_flush: Rc<Cell<bool>>,
    pub(in crate::wal) commit_offset_calls: Rc<Cell<u32>>,
}

impl Default for Provider {
    fn default() -> Self {
        Provider {
            commit_offset: Rc::new(Cell::new(i64::MAX)),
            flushes: Default::default(),
            fail_flush: Default::default(),
            commit_offset_calls: Default::default(),
        }
    }
}

impl CommitOffsetProvider for Provider {
    fn commit_offset(&self) -> i64 {
        self.commit_offset_calls
            .set(self.commit_offset_calls.get() + 1);
        self.commit_offset.get()
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        self.flushes.set(self.flushes.get() + 1);
        if self.fail_flush.get() {
            return Err("injected".into());
        }
        Ok(())
    }
}

fn segments_of(segment_size: u32) -> Options {
    Options {
        segment_size,
        sync_data: true,
    }
}

fn start(wal: &Rc<Wal<SimFs>>, provider: &Provider, runtime: &Runtime) -> Trimmer {
    let options = TrimmerOptions {
        retention: RETENTION,
        check_interval: CHECK_INTERVAL,
    };
    Trimmer::start(wal.clone(), provider.clone(), runtime.clone(), options)
}

fn trimming(
    wal: &Rc<Wal<SimFs>>,
    provider: &Provider,
    runtime: &Runtime,
) -> Trimming<SimFs, Provider> {
    Trimming::new(wal.clone(), provider.clone(), runtime.clone(), RETENTION)
}

async fn wal_with_expired_segments(fs: &SimFs, runtime: &Runtime) -> (Rc<Wal<SimFs>>, Vec<i64>) {
    let wal = Rc::new(open(fs, runtime, segments_of(128)).await);
    append(&wal, runtime, 0..=19).await;
    forget_recent(&wal);
    set_clock(runtime, 1000).await;
    let segments = segments(fs).await;
    assert!(segments.len() > 3);
    (wal, segments)
}

/// Appends entries whose timestamps are their offsets, in seconds of the
/// clock.
pub(in crate::wal) async fn append(
    wal: &Wal<SimFs>,
    runtime: &Runtime,
    offsets: RangeInclusive<i64>,
) {
    for offset in offsets {
        let entry = LogEntry {
            offset,
            value: offset.to_string().into_bytes(),
            timestamp: u64::try_from(clock_ms(runtime, offset as u64)).unwrap(),
            ..Default::default()
        };
        wal.append(&entry).await.unwrap();
    }
}

/// The milliseconds since the epoch at `seconds` into the simulation.
pub(in crate::wal) fn clock_ms(runtime: &Runtime, seconds: u64) -> i128 {
    let start = runtime.system_time() - (runtime.now() - Instant::default());
    let start = start.duration_since(UNIX_EPOCH).unwrap().as_millis();
    i128::try_from(start).unwrap() + i128::from(seconds * SECOND)
}

/// Moves the clock to `seconds` into the simulation, and lets the trimmer run
/// at that time.
pub(in crate::wal) async fn set_clock(runtime: &Runtime, seconds: u64) {
    let at = Instant::default() + Duration::from_secs(seconds);
    runtime.sleep_until(at).await;
    runtime.sleep(CHECK_INTERVAL * 2).await;
}

async fn segments(fs: &SimFs) -> Vec<i64> {
    list_segments(fs, Path::new(DIR)).await.unwrap()
}
