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

use crate::tests::{append_entries, entry, open, run, temp_dir};

#[test]
fn test_wal_sync_of_an_empty_log_does_nothing() {
    let dir = temp_dir();
    run(async |_| {
        let wal = open(dir.path()).await;
        wal.sync().await.unwrap();
        assert_eq!(wal.last_offset(), -1);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_syncs_share_the_one_that_runs() {
    let dir = temp_dir();
    run(async |runtime| {
        let wal = Rc::new(open(dir.path()).await);
        append_entries(&wal, 0..1, "A").await;
        let held = wal.hold_syncs().await;
        for offset in 1..4 {
            wal.append_async(&entry(offset, "A"), None).await.unwrap();
        }
        let syncs: Vec<_> = (1..4)
            .map(|offset| {
                let wal = Rc::clone(&wal);
                runtime.spawn(async move { wal.sync_to(offset).await })
            })
            .collect();
        runtime.sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(wal.last_offset(), 0);
        drop(held);
        for sync in syncs {
            sync.await.unwrap();
        }
        assert_eq!(wal.last_offset(), 3);
        wal.close().await.unwrap();
    });
}

#[test]
fn test_wal_sync_dropped_leaves_its_entries_pending() {
    let dir = temp_dir();
    run(async |runtime| {
        let wal = open(dir.path()).await;
        let crc = wal.append_async(&entry(0, "A"), None).await.unwrap();
        let held = wal.hold_syncs().await;
        let dropped = runtime
            .timeout(std::time::Duration::from_millis(1), wal.sync())
            .await;
        assert!(dropped.is_err());
        drop(held);
        wal.sync().await.unwrap();
        assert!(crc.crc().is_some());
        assert_eq!(wal.last_offset(), 0);
        wal.close().await.unwrap();
    });
}
