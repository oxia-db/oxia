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

use super::fixtures::*;

#[test]
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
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
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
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
