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
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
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
