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

use roble::FileFs;
use roble::sim::SimFs;

use oxia_rt::Runtime;

use super::*;
use crate::ReadWriteSegment;
use crate::segment_config::tests::{Crash, DIR, Fault, FaultFs, INJECTED, crash, create_file};

const ENTRIES: i64 = 3;

#[test]
fn test_read_only_segments_open_leaves_out_last_segment() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        let current = write_segments(&fs, 3).await;
        let group = open(&fs, &runtime).await;
        assert_eq!(group.get(0).await.unwrap().base_offset(), 0);
        assert_eq!(
            group.get(current - 1).await.unwrap().last_offset(),
            current - 1
        );
        assert!(matches!(
            group.get(current).await,
            Err(WalError::SegmentNotFound { offset }) if offset == current
        ));
        let ops = fs.ops();
        assert!(matches!(
            group.get(current).await,
            Err(WalError::SegmentNotFound { .. })
        ));
        assert_eq!(fs.ops(), ops);
        group.close().await.unwrap();
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_open_of_missing_directory() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        let group = ReadOnlySegments::open(fs, runtime, Path::new("missing"))
            .await
            .unwrap();
        assert!(matches!(
            group.get(0).await,
            Err(WalError::SegmentNotFound { offset: 0 })
        ));
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_open_fails_when_directory_cannot_be_listed() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        fs.fail_at(1);
        let err = ReadOnlySegments::open(fs.clone(), runtime, Path::new(DIR))
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .starts_with("failed to list files in wal directory"),
            "{err}"
        );
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_open_fails_on_malformed_segment_name() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        write_segments(&fs, 1).await;
        create_file(&fs, &Path::new(DIR).join("x.txnx"), &[]).await;
        let err = ReadOnlySegments::open(fs.clone(), runtime, Path::new(DIR))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, WalError::InvalidSegmentName { path }
                if path == Path::new("wal/x.txnx")),
            "{err}"
        );
    })
    .expect("compio starts");
}

#[test]
fn test_list_segments_finds_both_formats() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        for name in ["10.txn", "10.idx", "2.txnx", "2.idxx", "7.txnx", "notes"] {
            create_file(&fs, &Path::new(DIR).join(name), &[]).await;
        }
        assert_eq!(
            list_segments(&fs, Path::new(DIR)).await.unwrap(),
            [2, 7, 10]
        );
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_get_past_highest_segment() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        let current = write_segments(&fs, 2).await;
        let group = open(&fs, &runtime).await;
        assert!(matches!(
            group.get(current).await,
            Err(WalError::SegmentNotFound { offset }) if offset == current
        ));
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_get_fails_before_first_segment() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        write_segments(&fs, 2).await;
        let group = open(&fs, &runtime).await;
        assert!(matches!(
            group.get(-1).await,
            Err(WalError::SegmentNotFound { offset: -1 })
        ));
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_get_fails_when_file_is_missing() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        write_segments(&fs, 2).await;
        let group = open(&fs, &runtime).await;
        fs.remove(Path::new("wal/0.txnx")).await.unwrap();
        assert!(matches!(group.get(0).await, Err(WalError::Io { .. })));
        assert!(matches!(group.last_crc(0).await, Err(WalError::Io { .. })));
        assert!(open_segments(&group).is_empty());
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_get_shares_open_segment() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        write_segments(&fs, 2).await;
        let group = open(&fs, &runtime).await;
        let first = group.get(0).await.unwrap();
        let ops = fs.ops();
        let again = group.get(ENTRIES - 1).await.unwrap();
        assert!(Rc::ptr_eq(&first, &again));
        assert_eq!(fs.ops(), ops);
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_get_concurrent_opens_share_segment() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        write_segments(&fs, 2).await;
        let group = open(&fs, &runtime).await;
        fs.pause_at(1);
        let (a, b) = futures_join(group.get(0), group.get(1)).await;
        assert!(Rc::ptr_eq(&a.unwrap(), &b.unwrap()));
        assert_eq!(
            format!("{group:?}"),
            r#"ReadOnlySegments { base_path: "wal", all: {0, 3}, open: [0] }"#
        );
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_get_reports_close_of_duplicate() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        write_segments(&fs, 2).await;
        let faulty = FaultFs::new(fs.clone(), "wal/0.txnx", Fault::Close);
        let group = ReadOnlySegments::open(faulty, runtime, Path::new(DIR))
            .await
            .unwrap();
        fs.pause_at(1);
        let (a, b) = futures_join(group.get(0), group.get(1)).await;
        assert_eq!(a.unwrap().base_offset(), 0);
        assert!(b.unwrap_err().to_string().contains(INJECTED));
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_get_evicts_expired_segments() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        write_segments(&fs, 3).await;
        let group = open(&fs, &runtime).await;
        group.get(0).await.unwrap();
        group.get(ENTRIES).await.unwrap();

        // The first was opened two of MAX_OPEN_TIME before the eviction, the
        // second at its time
        let now = Instant::default() + MAX_OPEN_TIME * 2;
        let evicted = {
            let mut state = group.state.borrow_mut();
            state.open.get_mut(&0).unwrap().1 = Instant::default();
            state.open.get_mut(&ENTRIES).unwrap().1 = now;
            evict(&mut state.open, now)
        };
        assert_eq!(
            evicted.iter().map(|s| s.base_offset()).collect::<Vec<_>>(),
            [0]
        );
        release_all(evicted).await.unwrap();
        assert_eq!(open_segments(&group), [ENTRIES]);
        group.close().await.unwrap();
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_get_evicts_lowest_segments() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        write_segments(&fs, 7).await;
        let group = open(&fs, &runtime).await;
        for i in 0..7 {
            group.get(i * ENTRIES).await.unwrap();
        }
        assert_eq!(
            open_segments(&group),
            (2..7).map(|i| i * ENTRIES).collect::<Vec<_>>()
        );
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_get_reports_eviction_failure() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        write_segments(&fs, 7).await;
        let fs = FaultFs::new(fs, "wal/0.txnx", Fault::Close);
        let group = ReadOnlySegments::open(fs, runtime.clone(), Path::new(DIR))
            .await
            .unwrap();
        for i in 0..MAX_OPEN_SEGMENTS as i64 {
            group.get(i * ENTRIES).await.unwrap();
        }

        // One more evicts the lowest, whose release fails
        let next = MAX_OPEN_SEGMENTS as i64 * ENTRIES;
        let err = group.get(next).await.unwrap_err();
        assert!(err.to_string().contains(INJECTED), "{err}");
        assert_eq!(
            open_segments(&group),
            (1..=MAX_OPEN_SEGMENTS as i64)
                .map(|i| i * ENTRIES)
                .collect::<Vec<_>>()
        );
        group.close().await.unwrap();
        assert!(open_segments(&group).is_empty());
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_last_crc_reports_close_failure() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        write_segments(&fs, 7).await;
        let fs = FaultFs::new(fs, "wal/0.txnx", Fault::Close);
        let group = ReadOnlySegments::open(fs, runtime, Path::new(DIR))
            .await
            .unwrap();
        for i in 1..=MAX_OPEN_SEGMENTS as i64 {
            group.get(i * ENTRIES).await.unwrap();
        }
        let err = group.last_crc(0).await.unwrap_err();
        assert!(err.to_string().contains(INJECTED), "{err}");
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_last_crc() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        write_segments(&fs, 2).await;
        let group = open(&fs, &runtime).await;
        let next = ReadWriteSegment::open(fs.clone(), Path::new(DIR), ENTRIES, 1024, 0, None)
            .await
            .unwrap();
        let mut buf = Vec::new();
        let first = next.read(ENTRIES, &mut buf).await.unwrap();
        assert_eq!(group.last_crc(0).await.unwrap(), first.previous_crc);
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_trim() {
    Runtime::block_on_compio(|_| async move {
        let fs = SimFs::new();
        let current = write_segments(&fs, 4).await;
        crash(&fs, Crash::PowerLoss, move |fs, runtime| async move {
            let group = open(&fs, &runtime).await;
            let mut called = false;
            group
                .trim(2 * ENTRIES + 1, current, async || {
                    called = true;
                    Ok(())
                })
                .await
                .unwrap();
            assert!(called);
            assert_eq!(segment_files(&fs).await, [6, 6, 9, 9, current, current]);
            assert!(matches!(
                group.get(ENTRIES).await,
                Err(WalError::SegmentNotFound { .. })
            ));
            assert_eq!(
                group.get(2 * ENTRIES).await.unwrap().base_offset(),
                2 * ENTRIES
            );
            group
        })
        .await;
        assert_eq!(segment_files(&fs).await, [6, 6, 9, 9, current, current]);
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_trim_with_nothing_to_delete() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        let current = write_segments(&fs, 2).await;
        let group = open(&fs, &runtime).await;
        group
            .trim(ENTRIES - 1, current, async || panic!("nothing to delete"))
            .await
            .unwrap();
        group
            .trim(-5, current, async || panic!("nothing to delete"))
            .await
            .unwrap();
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_trim_fails_when_before_delete_fails() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        let current = write_segments(&fs, 2).await;
        let group = open(&fs, &runtime).await;
        let err = group
            .trim(current, current, async || Err(WalError::EmptyPayload))
            .await
            .unwrap_err();
        assert!(matches!(err, WalError::EmptyPayload));
        assert_eq!(group.get(0).await.unwrap().base_offset(), 0);
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_trim_at_current_segment_deletes_all_segments() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        let current = write_segments(&fs, 3).await;
        let group = open(&fs, &runtime).await;
        group.trim(current, current, async || Ok(())).await.unwrap();
        assert_eq!(segment_files(&fs).await, [current, current]);
        assert!(matches!(
            group.get(current - 1).await,
            Err(WalError::SegmentNotFound { .. })
        ));

        group.add(current);
        group
            .trim(current + 1, current, async || Ok(()))
            .await
            .unwrap();
        assert_eq!(segment_files(&fs).await, [current, current]);
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_trim_skips_missing_files() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        let current = write_segments(&fs, 3).await;
        let group = open(&fs, &runtime).await;
        fs.remove(Path::new("wal/0.txnx")).await.unwrap();
        group
            .trim(2 * ENTRIES, current, async || Ok(()))
            .await
            .unwrap();
        assert_eq!(segment_files(&fs).await, [6, 6, current, current]);
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_trim_reports_unremovable_file() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        let current = write_segments(&fs, 3).await;
        let faulty = FaultFs::new(fs.clone(), "wal/0.idxx", Fault::Remove);
        let group = ReadOnlySegments::open(faulty, runtime, Path::new(DIR))
            .await
            .unwrap();
        let err = group
            .trim(2 * ENTRIES, current, async || Ok(()))
            .await
            .unwrap_err();
        assert!(err.to_string().contains(INJECTED), "{err}");
        assert_eq!(segment_files(&fs).await, [0, 6, 6, current, current]);
        assert!(matches!(
            group.get(0).await,
            Err(WalError::SegmentNotFound { .. })
        ));
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_trim_reports_unlistable_segment() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        let current = write_segments(&fs, 3).await;
        let group = open(&fs, &runtime).await;
        fs.fail_at(1);
        let err = group
            .trim(2 * ENTRIES, current, async || Ok(()))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("failed to look for segment file"),
            "{err}"
        );
        assert_eq!(segment_files(&fs).await, [0, 0, 6, 6, current, current]);
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_trim_reports_directory_sync_failure() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        let current = write_segments(&fs, 2).await;
        let group = open(&fs, &runtime).await;
        fs.fail_at(7);
        let err = group
            .trim(current, current, async || Ok(()))
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .starts_with("failed to sync the wal directory"),
            "{err}"
        );
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_trim_keeps_held_segment_readable() {
    let dir = TempDir::new("trim-held");
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let current = write_segments_in(&FileFs, &dir.0, 2).await;
        let group = ReadOnlySegments::open(FileFs, Runtime::compio(), &dir.0)
            .await
            .unwrap();
        let held = group.get(0).await.unwrap();
        group.trim(current, current, async || Ok(())).await.unwrap();
        assert!(!dir.0.join("0.txnx").exists());
        assert!(!dir.0.join("0.idxx").exists());

        let mut buf = Vec::new();
        for offset in 0..ENTRIES {
            let record = held.read(offset, &mut buf).await.unwrap();
            assert_eq!(record.payload, format!("entry-{offset}").as_bytes());
        }
        release(held).await.unwrap();
    });
}

#[test]
fn test_list_segments_of_missing_directory() {
    let dir = TempDir::new("missing");
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let segments = list_segments(&FileFs, &dir.0.join("missing"))
            .await
            .unwrap();
        assert!(segments.is_empty());
    });
}

#[test]
fn test_read_only_segments_pop_highest() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        write_segments(&fs, 3).await;
        let group = open(&fs, &runtime).await;
        let opened = group.get(2 * ENTRIES).await.unwrap();
        let popped = group.pop_highest().await.unwrap().unwrap();
        assert!(Rc::ptr_eq(&opened, &popped));
        assert!(open_segments(&group).is_empty());

        let popped = group.pop_highest().await.unwrap().unwrap();
        assert_eq!(popped.base_offset(), ENTRIES);
        let popped = group.pop_highest().await.unwrap().unwrap();
        assert_eq!(popped.base_offset(), 0);
        assert!(group.pop_highest().await.unwrap().is_none());
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_pop_highest_fails_when_file_is_missing() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        write_segments(&fs, 2).await;
        let group = open(&fs, &runtime).await;
        fs.remove(Path::new("wal/3.txnx")).await.unwrap();
        let err = group.pop_highest().await.unwrap_err();
        assert!(matches!(err, WalError::Io { .. }), "{err}");
    })
    .expect("compio starts");
}

#[test]
fn test_read_only_segments_close_reports_failure() {
    Runtime::block_on_compio(|runtime| async move {
        let fs = SimFs::new();
        write_segments(&fs, 2).await;
        let fs = FaultFs::new(fs, "wal/0.txnx", Fault::Close);
        let group = ReadOnlySegments::open(fs, runtime, Path::new(DIR))
            .await
            .unwrap();
        group.get(0).await.unwrap();
        let held = group.get(ENTRIES).await.unwrap();
        let err = group.close().await.unwrap_err();
        assert!(err.to_string().contains(INJECTED), "{err}");
        assert!(open_segments(&group).is_empty());
        assert_eq!(held.base_offset(), ENTRIES);
        assert!(matches!(
            group.get(0).await,
            Err(WalError::SegmentNotFound { .. })
        ));
    })
    .expect("compio starts");
}

async fn open(fs: &SimFs, runtime: &Runtime) -> ReadOnlySegments<SimFs> {
    ReadOnlySegments::open(fs.clone(), runtime.clone(), Path::new(DIR))
        .await
        .unwrap()
}

async fn write_segments(fs: &SimFs, read_only: i64) -> i64 {
    write_segments_in(fs, Path::new(DIR), read_only).await
}

async fn write_segments_in<F: Fs>(fs: &F, dir: &Path, read_only: i64) -> i64 {
    let mut last_crc = 0;
    for i in 0..=read_only {
        let base_offset = i * ENTRIES;
        let entries = if i == read_only { 1 } else { ENTRIES };
        let segment = ReadWriteSegment::open(fs.clone(), dir, base_offset, 1024, last_crc, None)
            .await
            .unwrap();
        for offset in base_offset..base_offset + entries {
            segment
                .append(offset, format!("entry-{offset}").as_bytes())
                .unwrap();
        }
        segment.flush().await.unwrap();
        segment.sync_file_if_needed().await.unwrap();
        last_crc = segment.last_crc();
        segment.close().await.unwrap();
    }
    read_only * ENTRIES
}

async fn segment_files(fs: &SimFs) -> Vec<i64> {
    let mut offsets: Vec<i64> = fs
        .list(Path::new(DIR))
        .await
        .unwrap()
        .iter()
        .filter_map(|entry| entry.name.to_str()?.split('.').next()?.parse().ok())
        .collect();
    offsets.sort_unstable();
    offsets
}

fn open_segments<F: Fs>(group: &ReadOnlySegments<F>) -> Vec<i64> {
    group.state.borrow().open.keys().copied().collect()
}

async fn futures_join<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
    let (mut a, mut b) = (std::pin::pin!(a), std::pin::pin!(b));
    let (mut ra, mut rb) = (None, None);
    std::future::poll_fn(|cx| {
        if ra.is_none()
            && let std::task::Poll::Ready(v) = a.as_mut().poll(cx)
        {
            ra = Some(v);
        }
        if rb.is_none()
            && let std::task::Poll::Ready(v) = b.as_mut().poll(cx)
        {
            rb = Some(v);
        }
        if ra.is_some() && rb.is_some() {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
    (ra.unwrap(), rb.unwrap())
}

pub struct TempDir(pub PathBuf);

impl TempDir {
    pub fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("oxia-wal-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
