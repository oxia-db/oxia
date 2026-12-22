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
use std::path::Path;

use oxia_proto::replication::LogEntry;

use super::*;
use crate::tests::{OPTIONS, run, temp_dir};
use crate::{Factory, FactoryOptions, Wal};

#[derive(Default)]
pub(crate) struct FakeProvider {
    pub(crate) commit: Cell<i64>,
    pub(crate) flushes: Cell<u32>,
    pub(crate) fail_flush: Cell<bool>,
}

impl CommitOffsetProvider for FakeProvider {
    fn commit_offset(&self) -> i64 {
        self.commit.get()
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        if self.fail_flush.get() {
            return Err("flush failed".into());
        }
        self.flushes.set(self.flushes.get() + 1);
        Ok(())
    }
}

const MINUTE: u64 = 60_000;

fn timed(offset: i64, timestamp: u64) -> LogEntry {
    LogEntry {
        term: 1,
        offset,
        value: vec![b'x'; 100],
        timestamp,
        ..LogEntry::default()
    }
}

async fn timed_log(dir: &Path) -> (Wal, Log) {
    let slot = LogSlot::default();
    let wal = Wal::open_with(dir, OPTIONS, &[], |builder, _| {
        (builder, Some(slot.clone()))
    })
    .await
    .unwrap();
    for offset in 0..10 {
        wal.append(&timed(offset, offset as u64 * MINUTE))
            .await
            .unwrap();
    }
    let log = slot.log().unwrap();
    (wal, log)
}

fn at_minute(minute: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(minute * MINUTE)
}

fn trimming(
    provider: FakeProvider,
    runtime: &Runtime,
    retention: Duration,
) -> Trimming<FakeProvider> {
    Trimming::new(provider, runtime.clone(), TrimmerOptions { retention })
}

#[test]
fn test_trimming_offset_follows_the_retention() {
    let dir = temp_dir();
    run(async |runtime| {
        let (wal, log) = timed_log(dir.path()).await;
        let trimming = trimming(
            FakeProvider::default(),
            &runtime,
            Duration::from_secs(5 * 60),
        );
        let cases = [
            (4, None),
            (5, None),
            (6, Some(0)),
            (9, Some(3)),
            (100, Some(8)),
        ];
        for (minute, expected) in cases {
            let offset = trimming
                .trim_offset(&log, 9, at_minute(minute))
                .await
                .unwrap();
            assert_eq!(offset, expected, "minute {minute}");
        }
        wal.close().await.unwrap();
    });
}

#[test]
fn test_trimming_offset_stops_at_the_commit_offset() {
    let dir = temp_dir();
    run(async |runtime| {
        let (wal, log) = timed_log(dir.path()).await;
        let trimming = trimming(FakeProvider::default(), &runtime, Duration::from_secs(60));
        assert_eq!(
            trimming.trim_offset(&log, 4, at_minute(100)).await.unwrap(),
            Some(3)
        );
        assert_eq!(
            trimming.trim_offset(&log, 0, at_minute(100)).await.unwrap(),
            None
        );
        wal.close().await.unwrap();
    });
}

#[test]
fn test_trimming_offset_skips_an_empty_log() {
    let dir = temp_dir();
    run(async |runtime| {
        let slot = LogSlot::default();
        let wal = Wal::open_with(dir.path(), OPTIONS, &[], |builder, _| {
            (builder, Some(slot.clone()))
        })
        .await
        .unwrap();
        let log = slot.log().unwrap();
        let trimming = trimming(FakeProvider::default(), &runtime, Duration::from_secs(60));
        assert_eq!(
            trimming.trim_offset(&log, 9, at_minute(100)).await.unwrap(),
            None
        );
        wal.close().await.unwrap();
    });
}

#[test]
fn test_trimming_offset_fails_on_an_entry_it_cant_decode() {
    let dir = temp_dir();
    run(async |runtime| {
        let slot = LogSlot::default();
        let wal = Wal::open_with(dir.path(), OPTIONS, &[], |builder, _| {
            (builder, Some(slot.clone()))
        })
        .await
        .unwrap();
        let log = slot.log().unwrap();
        log.append(&[0xff, 0xff]).await.unwrap();
        let trimming = trimming(FakeProvider::default(), &runtime, Duration::from_secs(60));
        assert!(trimming.trim_offset(&log, 0, at_minute(100)).await.is_err());
        drop(log);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_trimming_commit_offset_before_the_log_opens() {
    run(async |runtime| {
        let provider = FakeProvider::default();
        provider.commit.set(7);
        let trimming = trimming(provider, &runtime, Duration::ZERO);
        assert_eq!(trimming.retention, DEFAULT_RETENTION);
        assert_eq!(Commit::commit_offset(&trimming).await, Some(7));
        trimming.provider.commit.set(-1);
        assert_eq!(Commit::commit_offset(&trimming).await, None);
    });
}

#[test]
fn test_trimming_flushes_the_database_before_a_trim() {
    run(async |runtime| {
        let mut trimming = trimming(FakeProvider::default(), &runtime, Duration::ZERO);
        trimming.set_metrics(Rc::new(Metrics::new(&[])));
        trimming.before_trim(3).await.unwrap();
        assert_eq!(trimming.provider.flushes.get(), 1);
        trimming.provider.fail_flush.set(true);
        let error = trimming.before_trim(3).await.unwrap_err();
        assert!(
            error.to_string().contains("failed to flush the database"),
            "{error}"
        );
        assert_eq!(trimming.provider.flushes.get(), 1);
    });
}

#[test]
fn test_factory_log_trims_itself_at_roll_over() {
    let dir = temp_dir();
    run(async |runtime| {
        let provider = Rc::new(FakeProvider::default());
        provider.commit.set(i64::MAX);
        let factory = Factory::new(
            runtime.clone(),
            FactoryOptions {
                base_dir: dir.path().to_path_buf(),
                log: OPTIONS,
                trimmer: TrimmerOptions {
                    retention: Duration::from_millis(1),
                },
                ..FactoryOptions::default()
            },
        );
        let wal = factory
            .new_wal("default", 1, Rc::clone(&provider))
            .await
            .unwrap();
        let mut offset = 0;
        while wal.first_offset() <= 0 {
            assert!(offset < 2000, "the log isn't trimmed");
            let entry = LogEntry {
                value: vec![b'x'; 1000],
                ..timed(offset, 0)
            };
            wal.append(&entry).await.unwrap();
            offset += 1;
            runtime.sleep(Duration::from_millis(1)).await;
        }
        assert!(provider.flushes.get() > 0);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_trimming_commit_offset_skips_the_trim_it_cant_compute() {
    let dir = temp_dir();
    run(async |runtime| {
        let slot = LogSlot::default();
        let wal = Wal::open_with(dir.path(), OPTIONS, &[], |builder, _| {
            (builder, Some(slot.clone()))
        })
        .await
        .unwrap();
        let log = slot.log().unwrap();
        log.append(&[0xff, 0xff]).await.unwrap();
        let provider = FakeProvider::default();
        provider.commit.set(0);
        let trimming = trimming(provider, &runtime, Duration::from_secs(60));
        trimming.slot.set(log);
        assert_eq!(Commit::commit_offset(&trimming).await, None);
        trimming.slot.clear();
        wal.close().await.unwrap();
    });
}

#[test]
fn test_trimming_offset_skips_a_commit_offset_before_the_first_entry() {
    let dir = temp_dir();
    run(async |runtime| {
        let slot = LogSlot::default();
        let wal = Wal::open_with(dir.path(), OPTIONS, &[], |builder, _| {
            (builder, Some(slot.clone()))
        })
        .await
        .unwrap();
        wal.append_async(&timed(10, 0), None).await.unwrap();
        wal.sync().await.unwrap();
        let log = slot.log().unwrap();
        let trimming = trimming(FakeProvider::default(), &runtime, Duration::from_secs(60));
        assert_eq!(
            trimming.trim_offset(&log, 5, at_minute(100)).await.unwrap(),
            None
        );
        wal.close().await.unwrap();
    });
}

#[test]
fn test_trimming_offset_fails_on_an_entry_it_cant_read() {
    let dir = temp_dir();
    run(async |runtime| {
        let slot = LogSlot::default();
        let wal = Wal::open_with(dir.path(), OPTIONS, &[], |builder, _| {
            (builder, Some(slot.clone()))
        })
        .await
        .unwrap();
        for offset in 0..3 {
            wal.append(&timed(offset, 0)).await.unwrap();
        }
        let log = slot.log().unwrap();
        for _ in 0..7 {
            log.append(&[0xff, 0xff]).await.unwrap();
        }
        let trimming = trimming(FakeProvider::default(), &runtime, Duration::from_secs(60));
        assert!(trimming.trim_offset(&log, 9, at_minute(100)).await.is_err());
        log.clone().close().await.unwrap();
        assert!(trimming.trim_offset(&log, 9, at_minute(100)).await.is_err());
        let _ = wal.close().await;
    });
}
