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

use std::time::Duration;

use compio_sim::fs::{Disk as SimDisk, DiskOp, OpFilter};
use oxia_rt::spawn;

use super::*;

#[test]
fn test_sim_file_fs_list_gives_the_files_and_directories_in_order() {
    crate::test(
        "test_sim_file_fs_list_gives_the_files_and_directories_in_order",
        || async {
            write("/d/b", b"abc").await;
            SimFileFs::default()
                .mkdir_all(Path::new("/d/a"))
                .await
                .unwrap();
            let entries = SimFileFs::default().list(Path::new("/d")).await.unwrap();
            assert_eq!(
                entries,
                [DirEntry::new("a", 0, true), DirEntry::new("b", 3, false)]
            );
        },
    );
}

#[test]
fn test_sim_file_fs_disk_usage_counts_the_files_of_every_directory() {
    crate::test(
        "test_sim_file_fs_disk_usage_counts_the_files_of_every_directory",
        || async {
            write("/d/a", b"abc").await;
            write("/d/e/f/b", b"defgh").await;
            let usage = SimFileFs::default()
                .disk_usage(Path::new("/d"))
                .await
                .unwrap();
            assert_eq!(usage, DiskUsage::new(8));
        },
    );
}

#[test]
fn test_sim_file_fs_leaves_out_what_is_removed_while_it_lists() {
    crate::test(
        "test_sim_file_fs_leaves_out_what_is_removed_while_it_lists",
        || async move {
            write("/d/a", b"abc").await;
            write("/d/b", b"de").await;
            let stat = || OpFilter::any().under("/d/a").kinds([DiskOp::Stat]);
            let removed = async || {
                oxia_rt::sleep(Duration::from_millis(1)).await;
                SimFileFs::default()
                    .remove(Path::new("/d/a"))
                    .await
                    .unwrap();
            };

            SimDisk::current().pause_at(1, Duration::from_millis(10), stat());
            let listing = spawn(async { SimFileFs::default().list(Path::new("/d")).await });
            removed().await;
            let entries = listing.await.unwrap().unwrap();
            assert_eq!(entries, [DirEntry::new("b", 2, false)]);

            write("/d/a", b"abc").await;
            SimDisk::current().pause_at(1, Duration::from_millis(10), stat());
            let usage = spawn(async { SimFileFs::default().disk_usage(Path::new("/d")).await });
            removed().await;
            assert_eq!(usage.await.unwrap().unwrap(), DiskUsage::new(2));
        },
    );
}

#[test]
fn test_sim_file_fs_link_shares_the_file() {
    crate::test("test_sim_file_fs_link_shares_the_file", || async {
        write("/d/a", b"abc").await;
        SimFileFs::default()
            .link(Path::new("/d/a"), Path::new("/d/b"))
            .await
            .unwrap();
        assert_eq!(compio::fs::read("/d/b").await.unwrap(), b"abc");
    });
}

#[test]
fn test_sim_file_disk_sets_the_length_and_syncs_the_data_of_its_file() {
    crate::test(
        "test_sim_file_disk_sets_the_length_and_syncs_the_data_of_its_file",
        || async {
            write("/d/a", b"abcde").await;
            let path = Path::new("/d/a");
            let disk = SimFileFs::default()
                .open(path, Access::ReadWrite)
                .await
                .unwrap();
            disk.set_len(3).await.unwrap();
            let syncs = OpFilter::any().under(path).kinds([DiskOp::DataSync]);
            let before = SimDisk::current().ops(&syncs);
            disk.sync_data(()).await.unwrap();
            assert_eq!(SimDisk::current().ops(&syncs), before + 1);
            disk.close().await.unwrap();
            assert_eq!(compio::fs::read(path).await.unwrap(), b"abc");
        },
    );
}

#[test]
fn test_sim_file_fs_lock_keeps_out_a_second_owner() {
    crate::test("test_sim_file_fs_lock_keeps_out_a_second_owner", || async {
        SimFileFs::default()
            .mkdir_all(Path::new("/d"))
            .await
            .unwrap();
        let lock = SimFileFs::default()
            .lock(Path::new("/d/LOCK"))
            .await
            .unwrap();
        let second = SimFileFs::default().lock(Path::new("/d/LOCK")).await;
        assert!(matches!(second, Err(roble::Error::Locked)), "{second:?}");
        drop(lock);
    });
}

#[test]
fn test_sim_file_fs_fails_as_its_disk() {
    crate::test("test_sim_file_fs_fails_as_its_disk", || async {
        let missing = Path::new("/missing");
        assert!(SimFileFs::default().list(missing).await.is_err());
        assert!(SimFileFs::default().disk_usage(missing).await.is_err());
        assert!(
            SimFileFs::default()
                .lock(&missing.join("LOCK"))
                .await
                .is_err()
        );
        write("/d/a", b"abc").await;
        assert!(
            SimFileFs::default()
                .mkdir_all(Path::new("/d/a/b"))
                .await
                .is_err()
        );

        SimDisk::current().fail_at(1, libc::EIO, OpFilter::any().kinds([DiskOp::Lock]));
        assert!(
            SimFileFs::default()
                .lock(Path::new("/d/LOCK"))
                .await
                .is_err()
        );
        SimDisk::current().fail_at(1, libc::EIO, OpFilter::any().kinds([DiskOp::Stat]));
        assert!(SimFileFs::default().list(Path::new("/d")).await.is_err());
    });
}

/// Writes `bytes` to the file at `path`, making its directories.
async fn write(path: &str, bytes: &[u8]) {
    let path = Path::new(path);
    SimFileFs::default()
        .mkdir_all(path.parent().unwrap())
        .await
        .unwrap();
    compio::fs::write(path, bytes.to_vec()).await.0.unwrap();
}
