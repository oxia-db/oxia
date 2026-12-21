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

use roble::sim::SimFs;

use super::*;
use crate::Options;
use crate::log::tests::{forget_recent, open, simulate, txn_path};
use crate::readonly_segments::list_segments;
use crate::segment_config::tests::DIR;

// The entries are a second apart, from at(0): a trimming at `at(seconds)`
// finds those up to `seconds - 2` past the retention.
const SECOND: u64 = 1000;
const START_SECS: u64 = 1_767_225_600;
pub const RETENTION: Duration = Duration::from_secs(2);
pub const CHECK_INTERVAL: Duration = Duration::from_millis(10);
const HOUR: Duration = Duration::from_secs(60 * 60);

#[test]
fn test_trimmer_flushes_database_before_deleting_segments() {
    simulate(async |fs, runtime| {
        let wal = Rc::new(open(&fs, &runtime, segments_of(1024)).await);
        append(&wal, 0..=99, at(0)).await;
        let segments = segments(&fs).await;
        assert!(segments.len() >= 3);
        let second = segments[1];
        let provider = Provider::default();
        let trimming = trimming(&wal, &provider);

        // Trimming the first segment partially deletes none, and doesn't flush.
        trimming.trim(at((second + 1) as u64)).await.unwrap();
        assert_eq!(wal.first_offset(), second - 1);
        assert_eq!(provider.flushes.get(), 0);

        // Trimming past it deletes it once the flush succeeds.
        provider.fail_flush.set(true);
        let err = trimming.trim(at((second + 2) as u64)).await.unwrap_err();
        assert!(matches!(err, WalError::FlushDatabase { .. }), "{err}");
        assert_eq!(provider.flushes.get(), 1);
        assert_eq!(wal.first_offset(), second - 1);
        assert!(self::segments(&fs).await.contains(&0));

        provider.fail_flush.set(false);
        trimming.trim(at((second + 2) as u64)).await.unwrap();
        assert_eq!(wal.first_offset(), second);
        assert!(!self::segments(&fs).await.contains(&0));

        wal.close().await.unwrap();
    });
}

/// The trimmer trims the entries past the retention by the runtime's clock,
/// every check interval: those an hour old, and not those an hour ahead.
#[test]
fn test_trimmer() {
    simulate(async |fs, runtime| {
        let wal = Rc::new(open(&fs, &runtime, segments_of(10 * 1024)).await);
        append_around(&wal, runtime.system_time()).await;
        let provider = Provider::default();
        let trimmer = start(&wal, &provider, &runtime);

        eventually(&runtime, || wal.first_offset() == 49).await;
        assert_eq!(wal.last_offset(), 99);

        trimmer.close().await;
        wal.close().await.unwrap();
    });
}

#[test]
fn test_trimming_trims_the_entries_past_the_retention() {
    simulate(async |fs, runtime| {
        let wal = Rc::new(open(&fs, &runtime, segments_of(10 * 1024)).await);
        append(&wal, 0..=99, at(0)).await;
        let trimming = trimming(&wal, &Provider::default());

        // The first entry isn't past the retention yet, nor at its edge
        trimming.trim(at(1)).await.unwrap();
        assert_eq!((wal.first_offset(), wal.last_offset()), (0, 99));
        trimming.trim(at(2)).await.unwrap();
        assert_eq!((wal.first_offset(), wal.last_offset()), (0, 99));
        trimming.trim(at(5)).await.unwrap();
        assert_eq!(wal.first_offset(), 3);
        trimming.trim(at(89)).await.unwrap();
        assert_eq!(wal.first_offset(), 87);

        wal.close().await.unwrap();
    });
}

#[test]
fn test_trimmer_trims_up_to_commit_offset() {
    simulate(async |fs, runtime| {
        let wal = Rc::new(open(&fs, &runtime, segments_of(128 * 1024)).await);
        let provider = Provider::default();
        provider.commit_offset.set(INVALID_OFFSET);
        let trimming = trimming(&wal, &provider);
        append(&wal, 0..=99, at(0)).await;

        trimming.trim(at(5)).await.unwrap();
        assert_eq!((wal.first_offset(), wal.last_offset()), (0, 99));
        provider.commit_offset.set(2);
        trimming.trim(at(5)).await.unwrap();
        assert_eq!(wal.first_offset(), 2);

        trimming.trim(at(89)).await.unwrap();
        assert_eq!((wal.first_offset(), wal.last_offset()), (2, 99));
        provider.commit_offset.set(100);
        trimming.trim(at(89)).await.unwrap();
        assert_eq!(wal.first_offset(), 87);

        wal.close().await.unwrap();
    });
}

#[test]
fn test_trimmer_close_stops_the_trimming() {
    simulate(async |fs, runtime| {
        let wal = Rc::new(open(&fs, &runtime, segments_of(1024)).await);
        let provider = Provider::default();
        let trimmer = start(&wal, &provider, &runtime);
        trimmer.close().await;

        // Entries an hour old, which a running trimmer would trim at its next
        // pass: ten passes go by without one
        append(&wal, 0..=99, runtime.system_time() - HOUR).await;
        runtime.sleep(CHECK_INTERVAL * 10).await;
        assert_eq!(wal.first_offset(), 0);
        assert_eq!(provider.commit_offset_calls.get(), 0);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_trimmer_logs_failure() {
    let logs = crate::segment_config::tests::capture_logs(|| {
        simulate(async |fs, runtime| {
            let wal = Rc::new(open(&fs, &runtime, segments_of(1024)).await);
            append(&wal, 0..=99, runtime.system_time() - HOUR).await;
            let provider = Provider::default();
            provider.fail_flush.set(true);
            let trimmer = start(&wal, &provider, &runtime);
            eventually(&runtime, || provider.flushes.get() > 0).await;
            trimmer.close().await;
            wal.close().await.unwrap();
        });
    });
    let logs = logs.join("\n");
    assert!(logs.contains("Failed to trim the wal"), "{logs}");
    assert!(logs.contains("failed to flush the database"), "{logs}");
}

#[test]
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
            append(&wal, 0..=99, at(0)).await;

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

            append(&wal, next_offset..=next_offset + 99, at(0)).await;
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
            trimming(&wal, &Provider::default())
                .trim(at((next_offset + 52) as u64))
                .await
                .unwrap();
            assert_eq!(wal.first_offset(), next_offset + 50);
            wal.close().await.unwrap();
        });
    }
}

#[test]
fn test_trimming_skips_empty_wal() {
    simulate(async |fs, runtime| {
        let wal = Rc::new(open(&fs, &runtime, segments_of(128)).await);
        trimming(&wal, &Provider::default())
            .trim(at(1000))
            .await
            .unwrap();
        assert_eq!(
            (wal.first_offset(), wal.last_offset()),
            (INVALID_OFFSET, INVALID_OFFSET)
        );
    });
}

#[test]
fn test_trimming_deletes_last_read_only_segment_up_to_commit_offset() {
    simulate(async |fs, runtime| {
        let (wal, segments) = wal_with_expired_segments(&fs, &runtime).await;
        let current = *segments.last().unwrap();
        let provider = Provider::default();
        let trimming = trimming(&wal, &provider);

        provider.commit_offset.set(current - 1);
        trimming.trim(at(1000)).await.unwrap();
        assert_eq!(wal.first_offset(), current - 1);
        assert_eq!(self::segments(&fs).await, segments[segments.len() - 2..]);

        provider.commit_offset.set(i64::MAX);
        trimming.trim(at(1000)).await.unwrap();
        assert_eq!(wal.first_offset(), 19);
        assert_eq!(self::segments(&fs).await, [current]);

        trimming.trim(at(1000)).await.unwrap();
        assert_eq!(wal.first_offset(), 19);
    });
}

#[test]
fn test_trimming_fails_when_first_entry_is_unreadable() {
    simulate(async |fs, runtime| {
        let (wal, segments) = wal_with_expired_segments(&fs, &runtime).await;
        fs.remove(&txn_path(segments[0])).await.unwrap();

        let err = trimming(&wal, &Provider::default())
            .trim(at(1000))
            .await
            .unwrap_err();
        assert!(matches!(err, WalError::Io { .. }), "{err}");
        assert_eq!(wal.first_offset(), 0);
    });
}

#[test]
fn test_trimming_fails_when_binary_search_hits_unreadable_entry() {
    simulate(async |fs, runtime| {
        let (wal, segments) = wal_with_expired_segments(&fs, &runtime).await;
        // The first probe of the search over [0, 19].
        let holding = *segments.iter().rfind(|&&s| s <= 10).unwrap();
        assert_ne!(holding, segments[0]);
        assert_ne!(holding, *segments.last().unwrap());
        fs.remove(&txn_path(holding)).await.unwrap();

        let err = trimming(&wal, &Provider::default())
            .trim(at(1000))
            .await
            .unwrap_err();
        assert!(matches!(err, WalError::Io { .. }), "{err}");
        assert_eq!(wal.first_offset(), 0);
    });
}

#[test]
fn test_trimming_fails_when_binary_search_entry_is_trimmed() {
    simulate(async |fs, runtime| {
        let (wal, _) = wal_with_expired_segments(&fs, &runtime).await;
        wal.trim(10, wal.generation(), async || Ok(()))
            .await
            .unwrap();

        // Only the entries before 5 expired: the search probes 10, then 5,
        // which the log no longer holds.
        let cutoff = millis(at(5)) - i128::from(SECOND);
        let err = trimming(&wal, &Provider::default())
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
        let segment = crate::ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, 1024, 0, None)
            .await
            .unwrap();
        segment.append(0, &[0xff]).unwrap();
        segment.close().await.unwrap();
        wal.close().await.unwrap();
        let wal = Rc::new(open(&fs, &runtime, segments_of(1024)).await);

        let err = trimming(&wal, &Provider::default())
            .trim(at(1000))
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
fn test_trimmer_uses_default_check_interval_for_zero() {
    let options = |check_interval| TrimmerOptions {
        retention: RETENTION,
        check_interval,
    };
    assert_eq!(
        check_interval(&options(Duration::ZERO)),
        DEFAULT_CHECK_INTERVAL
    );
    assert_eq!(check_interval(&options(CHECK_INTERVAL)), CHECK_INTERVAL);
}

#[test]
fn test_trimming_uses_default_retention_for_zero() {
    simulate(async |fs, runtime| {
        let wal = Rc::new(open(&fs, &runtime, segments_of(1024)).await);
        let trimming = Trimming::new(wal, Provider::default(), Duration::ZERO);
        assert_eq!(trimming.retention, DEFAULT_RETENTION);
    });
}

#[derive(Clone)]
pub struct Provider {
    pub commit_offset: Rc<Cell<i64>>,
    pub flushes: Rc<Cell<u32>>,
    pub fail_flush: Rc<Cell<bool>>,
    pub commit_offset_calls: Rc<Cell<u32>>,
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

fn trimming(wal: &Rc<Wal<SimFs>>, provider: &Provider) -> Trimming<SimFs, Provider> {
    Trimming::new(wal.clone(), provider.clone(), RETENTION)
}

async fn wal_with_expired_segments(fs: &SimFs, runtime: &Runtime) -> (Rc<Wal<SimFs>>, Vec<i64>) {
    let wal = Rc::new(open(fs, runtime, segments_of(128)).await);
    append(&wal, 0..=19, at(0)).await;
    forget_recent(&wal);
    let segments = segments(fs).await;
    assert!(segments.len() > 3);
    (wal, segments)
}

/// Appends entries whose timestamps are `start` plus their offsets in seconds.
pub async fn append(wal: &Wal<SimFs>, offsets: RangeInclusive<i64>, start: SystemTime) {
    for offset in offsets {
        let timestamp = start + Duration::from_secs(offset as u64);
        let entry = LogEntry {
            offset,
            value: offset.to_string().into_bytes(),
            timestamp: u64::try_from(millis(timestamp)).unwrap(),
            ..Default::default()
        };
        wal.append(&entry).await.unwrap();
    }
}

/// Appends the entries 0 to 49, an hour before `now`, and 50 to 99, an hour
/// after it: a trimming by a clock near `now` trims up to 49.
pub async fn append_around(wal: &Wal<SimFs>, now: SystemTime) {
    append(wal, 0..=49, now - HOUR).await;
    append(wal, 50..=99, now + HOUR - Duration::from_secs(50)).await;
}

/// The time `seconds` after the first entry.
fn at(seconds: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(START_SECS + seconds)
}

fn millis(time: SystemTime) -> i128 {
    i128::try_from(time.duration_since(UNIX_EPOCH).unwrap().as_millis()).unwrap()
}

/// Waits until `condition` holds, checking every check interval.
pub async fn eventually(runtime: &Runtime, condition: impl Fn() -> bool) {
    for _ in 0..1000 {
        if condition() {
            return;
        }
        runtime.sleep(CHECK_INTERVAL).await;
    }
    panic!("the condition never held");
}

async fn segments(fs: &SimFs) -> Vec<i64> {
    list_segments(fs, Path::new(DIR)).await.unwrap()
}
