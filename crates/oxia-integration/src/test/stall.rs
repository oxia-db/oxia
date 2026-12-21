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
use std::time::Duration;

use oxia_rt::Runtime;
use roble::sim::{SimDisk, SimFs};

use super::*;

#[test]
fn test_stall_fs_holds_the_matching_operation_until_released() {
    crate::test(|runtime| async move {
        let fs = files().await;
        let stall = fs.stall(Match::new(Operation::Write, "/wal/"));
        assert!(!stall.is_stalled());

        let wal = fs.create(Path::new("/oxia/wal/0")).await.unwrap();
        let written = Rc::new(Cell::new(false));
        let write = runtime.spawn({
            let written = Rc::clone(&written);
            async move {
                let (result, _) = wal.write(WriteBuf::new(b"entry".to_vec()), 0, ()).await;
                written.set(true);
                result.unwrap();
                wal
            }
        });
        assert_eq!(stall.stalled().await, PathBuf::from("/oxia/wal/0"));
        assert!(stall.is_stalled());

        // Another file, and the other operations, go on
        let db = fs.create(Path::new("/oxia/db/0")).await.unwrap();
        let (result, _) = db.write(WriteBuf::new(b"record".to_vec()), 0, ()).await;
        result.unwrap();
        runtime.sleep(Duration::from_secs(3600)).await;
        assert!(!written.get());

        stall.release();
        let wal = write.await;
        assert!(written.get());
        assert_eq!(read(&wal, 5).await, b"entry");
        // Only the next operation stalls
        let (result, _) = wal.write(WriteBuf::new(b"again".to_vec()), 5, ()).await;
        result.unwrap();
        wal.sync(()).await.unwrap();
        let durable = fs.inner().durable(Path::new("/oxia/wal/0"));
        assert_eq!(durable.unwrap(), b"entryagain");
    });
}

#[test]
fn test_stall_fs_matches_either_path_of_a_rename() {
    crate::test(|runtime| async move {
        let fs = files().await;
        drop(fs.create(Path::new("/oxia/db/0")).await.unwrap());
        let stall = fs.stall(Match::new(Operation::Rename, "MANIFEST"));
        let renamed = runtime.spawn({
            let fs = fs.clone();
            async move {
                let (from, to) = (Path::new("/oxia/db/0"), Path::new("/oxia/db/MANIFEST"));
                fs.rename(from, to).await
            }
        });
        assert_eq!(stall.stalled().await, PathBuf::from("/oxia/db/0"));
        // Dropped, it releases the operation
        drop(stall);
        renamed.await.unwrap();
        let names = fs.list(Path::new("/oxia/db")).await.unwrap();
        assert_eq!(names.len(), 1);
    });
}

#[test]
fn test_stall_fs_stalls_each_operation_once_in_the_order_armed() {
    crate::test(|runtime| async move {
        let fs = files().await;
        let first = fs.stall(Match::new(Operation::Sync, ""));
        let second = fs.stall(Match::new(Operation::Sync, ""));
        let disk = Rc::new(fs.create(Path::new("/oxia/wal/1")).await.unwrap());
        let syncs: Vec<_> = (0..2)
            .map(|_| runtime.spawn(sync(Rc::clone(&disk))))
            .collect();
        first.stalled().await;
        second.stalled().await;
        first.release();
        second.release();
        for synced in syncs {
            synced.await;
        }
        // A stall released before any operation reached it is disarmed
        let disarmed = fs.stall(Match::new(Operation::Read, ""));
        disarmed.release();
        assert_eq!(read(&*disk, 0).await, b"");
        assert!(!disarmed.is_stalled());
    });
}

#[test]
fn test_stall_fs_stalls_every_operation_of_its_kind() {
    crate::test(|runtime| async move {
        let fs = files().await;
        let dir = Path::new("/oxia/db");
        let file = Path::new("/oxia/db/0");
        stalled(&runtime, &fs, Operation::Create, file, |fs| async move {
            drop(fs.create(Path::new("/oxia/db/0")).await.unwrap());
        })
        .await;
        stalled(&runtime, &fs, Operation::Link, file, |fs| async move {
            let (from, to) = (Path::new("/oxia/db/0"), Path::new("/oxia/db/1"));
            fs.link(from, to).await.unwrap();
        })
        .await;
        let other = Path::new("/oxia/db/1");
        stalled(&runtime, &fs, Operation::Remove, other, |fs| async move {
            fs.remove(Path::new("/oxia/db/1")).await.unwrap();
        })
        .await;
        stalled(&runtime, &fs, Operation::List, dir, |fs| async move {
            fs.list(Path::new("/oxia/db")).await.unwrap();
        })
        .await;
        stalled(
            &runtime,
            &fs,
            Operation::MakeDirectory,
            dir,
            |fs| async move {
                fs.mkdir_all(Path::new("/oxia/db")).await.unwrap();
            },
        )
        .await;
        stalled(
            &runtime,
            &fs,
            Operation::SyncDirectory,
            dir,
            |fs| async move {
                fs.sync_dir(Path::new("/oxia/db")).await.unwrap();
            },
        )
        .await;
        stalled(&runtime, &fs, Operation::DiskUsage, dir, |fs| async move {
            fs.disk_usage(Path::new("/oxia/db")).await.unwrap();
        })
        .await;
        let lock = Path::new("/oxia/db/LOCK");
        stalled(&runtime, &fs, Operation::Lock, lock, |fs| async move {
            drop(fs.lock(Path::new("/oxia/db/LOCK")).await.unwrap());
        })
        .await;
        stalled(&runtime, &fs, Operation::Open, file, |fs| async move {
            open(fs).await;
        })
        .await;
        stalled(&runtime, &fs, Operation::Length, file, |fs| async move {
            open(fs).await.len().await.unwrap();
        })
        .await;
        stalled(&runtime, &fs, Operation::Sync, file, |fs| async move {
            open(fs).await.sync_data(()).await.unwrap();
        })
        .await;
        stalled(&runtime, &fs, Operation::SetLength, file, |fs| async move {
            open(fs).await.set_len(4).await.unwrap();
        })
        .await;
        stalled(&runtime, &fs, Operation::Close, file, |fs| async move {
            open(fs).await.close().await.unwrap();
        })
        .await;
        stalled(&runtime, &fs, Operation::Read, file, |fs| async move {
            assert_eq!(read(&open(fs).await, 4).await, [0; 4]);
        })
        .await;
        // The second open of a reopen is the one that stalls
        let opened = open(fs.clone()).await;
        opened.advise_random();
        assert!(fs.inner().advised_random(file));
        let stall = fs.stall(Match::new(Operation::Open, "/oxia/db/0"));
        let reopening = runtime.spawn(async move { opened.reopen_sequential().await.unwrap() });
        assert_eq!(stall.stalled().await, file);
        stall.release();
        assert_eq!(read(&reopening.await, 4).await, [0; 4]);
    });
}

/// A disk whose directories `/oxia/db` and `/oxia/wal` exist.
async fn files() -> StallFs<SimFs> {
    let fs = StallFs::new(SimFs::new());
    fs.mkdir_all(Path::new("/oxia/db")).await.unwrap();
    fs.mkdir_all(Path::new("/oxia/wal")).await.unwrap();
    fs
}

/// Runs `operation` on `fs` in a task, and checks that it stalls on its
/// operation of `kind` on `path` until released.
async fn stalled<O, Fut>(
    runtime: &Runtime,
    fs: &StallFs<SimFs>,
    kind: Operation,
    path: &Path,
    operation: O,
) where
    O: FnOnce(StallFs<SimFs>) -> Fut,
    Fut: Future<Output = ()> + 'static,
{
    let stall = fs.stall(Match::new(kind, path.to_string_lossy()));
    let done = Rc::new(Cell::new(false));
    let task = runtime.spawn({
        let (done, operation) = (Rc::clone(&done), operation(fs.clone()));
        async move {
            operation.await;
            done.set(true);
        }
    });
    assert_eq!(stall.stalled().await, path, "{kind:?}");
    runtime.sleep(Duration::from_secs(60)).await;
    assert!(!done.get(), "{kind:?} went on while stalled");
    stall.release();
    task.await;
}

async fn open(fs: StallFs<SimFs>) -> StallDisk<SimDisk> {
    let path = Path::new("/oxia/db/0");
    fs.open(path, Access::ReadWrite).await.unwrap()
}

async fn sync(disk: Rc<StallDisk<SimDisk>>) {
    disk.sync(()).await.unwrap();
}

async fn read<D: Disk<Class = ()>>(disk: &D, len: usize) -> Vec<u8> {
    let (result, buf) = disk.read(ReadBuf::with_len(len), 0, ()).await;
    result.unwrap();
    buf.into_vec()
}
