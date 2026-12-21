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
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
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
