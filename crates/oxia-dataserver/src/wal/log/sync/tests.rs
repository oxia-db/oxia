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
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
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
