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

use std::path::PathBuf;

use roble::sim::{SimDisk, SimFs};
use roble::{DirEntry, DiskUsage, FileFs};

use super::*;

/// The directory of the file, in the simulated filesystem.
const DIR: &str = "dir";

const FILE_NAME: &str = "file";

/// The operations of a replacement, as SimFs counts them from one.
const MKDIR: u64 = 1;
const CREATE: u64 = 2;
const WRITE: u64 = 3;
const SYNC: u64 = 4;
const RENAME: u64 = 5;
const SYNC_DIR: u64 = 6;

const OLD: &[u8] = b"the old content";
const NEW: &[u8] = b"new";

#[compio::test]
async fn test_read_file() {
    simulate(async |fs| {
        assert_eq!(read_file(&fs, &path()).await.unwrap(), None);

        for bytes in [b"".as_slice(), OLD] {
            replace_file(&fs, &path(), bytes.to_vec()).await.unwrap();
            let read = read_file(&fs, &path()).await.unwrap();
            assert_eq!(read.as_deref(), Some(bytes));
        }
        // The file was read, so its close doesn't matter
        let read = read_file(&FailingCloseFs(fs), &path()).await.unwrap();
        assert_eq!(read.as_deref(), Some(OLD));
    })
    .await;
}

/// A file that can't be opened isn't a missing one.
#[compio::test]
async fn test_read_file_fails() {
    simulate(async |fs| {
        replace_file(&fs, &path(), OLD.to_vec()).await.unwrap();
        fs.fail_at(1);
        assert!(read_file(&fs, &path()).await.is_err());
    })
    .await;
}

/// Go's TestWriteJSONAtomicallyCreatesParentDirectoryAndFile, on the disk,
/// where the directories can be seen.
#[compio::test]
async fn test_replace_file_creates_directory_and_file() {
    let temp = std::env::temp_dir().join(format!("oxia-content-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&temp);
    let path = temp.join("parent/dir/file");
    replace_file(&FileFs, &path, NEW.to_vec()).await.unwrap();
    let written = std::fs::read(&path);
    let _ = std::fs::remove_dir_all(&temp);
    assert_eq!(written.unwrap(), NEW);
}

/// The temporary file has the name of the file, so that the next write finds what
/// one that a crash cut left.
#[compio::test]
async fn test_replace_file_replaces_what_a_cut_write_left() {
    simulate(async |fs| {
        let left = Path::new(DIR).join(".file.tmp");
        replace_file(&fs, &left, OLD.to_vec()).await.unwrap();
        replace_file(&fs, &path(), NEW.to_vec()).await.unwrap();
        assert_eq!(files(&fs).await, [(FILE_NAME.into(), NEW.to_vec())]);
    })
    .await;
}

#[compio::test]
async fn test_replace_file_refuses_a_path_without_a_name() {
    simulate(async |fs| {
        for path in ["", "/", "dir/.."] {
            let replaced = replace_file(&fs, Path::new(path), NEW.to_vec()).await;
            assert!(replaced.is_err(), "{path}");
        }
        assert_eq!(fs.ops(), 0);
    })
    .await;
}

/// Go's TestWriteJSONToFileParentIsFile: the directory can't be created, and
/// nothing is written.
#[compio::test]
async fn test_replace_file_fails_to_create_the_directory() {
    assert_fails_at(MKDIR, OLD).await;
}

/// Go's TestWriteJSONToFileReadOnlyDirectory: the temporary file can't be
/// created, and nothing is written.
#[compio::test]
async fn test_replace_file_fails_to_create_the_temporary_file() {
    assert_fails_at(CREATE, OLD).await;
}

/// Go's TestWriteJSONToFileTempFileFailures: the write, the sync or the close
/// of the temporary file fails, which leaves the file as it was and removes the
/// temporary file. SimFs can't fail a close, so a filesystem whose disks can
/// fails it.
#[compio::test]
async fn test_replace_file_fails_to_write_sync_or_close() {
    for op in [WRITE, SYNC] {
        assert_fails_at(op, OLD).await;
    }
    simulate(async |fs| {
        replace_file(&fs, &path(), OLD.to_vec()).await.unwrap();
        let failing = FailingCloseFs(fs.clone());
        let replaced = replace_file(&failing, &path(), NEW.to_vec()).await;
        assert!(replaced.is_err());
        assert_eq!(files(&fs).await, [(FILE_NAME.into(), OLD.to_vec())]);
    })
    .await;
}

/// Go's TestWriteJSONToFileTargetIsDirectory: the rename fails, which leaves
/// the file as it was and removes the temporary file.
#[compio::test]
async fn test_replace_file_fails_to_rename() {
    assert_fails_at(RENAME, OLD).await;
}

/// Go's TestWriteJSONToFileUnreadableDirectory: the sync of the directory
/// fails, after the new file took the old one's place.
#[compio::test]
async fn test_replace_file_fails_to_sync_the_directory() {
    assert_fails_at(SYNC_DIR, NEW).await;
}

/// A crash after any operation of a replacement leaves the file that was there
/// before, or none, byte for byte, until the directory is synced, and the new one
/// after. The directory is there for good before. Not in the Go tests.
#[compio::test]
async fn test_replace_file_crash_at_each_operation() {
    for old in [None, Some(OLD)] {
        for op in 0..=SYNC_DIR {
            simulate(async |fs| {
                fs.mkdir_all(Path::new(DIR)).await.unwrap();
                fs.sync_dir(Path::new(".")).await.unwrap();
                if let Some(old) = old {
                    replace_file(&fs, &path(), old.to_vec()).await.unwrap();
                }
                fs.fail_at(op + 1);
                let replaced = replace_file(&fs, &path(), NEW.to_vec()).await;
                fs.stop_failing();
                fs.crash();
                assert_eq!(replaced.is_ok(), op == SYNC_DIR, "{op}");
                let expected = if op == SYNC_DIR { Some(NEW) } else { old };
                assert_eq!(fs.durable(&path()).as_deref(), expected, "{op}");
                let read = read_file(&fs, &path()).await.unwrap();
                assert_eq!(read.as_deref(), expected, "{op}");
            })
            .await;
        }
    }
}

/// Checks that a replacement whose operation `op` fails returns the error, and
/// leaves `left` in the file, and no other file.
async fn assert_fails_at(op: u64, left: &[u8]) {
    simulate(async |fs| {
        replace_file(&fs, &path(), OLD.to_vec()).await.unwrap();
        fs.fail_at(op);
        let replaced = replace_file(&fs, &path(), NEW.to_vec()).await;
        fs.stop_failing();
        assert!(replaced.is_err(), "{op}");
        assert_eq!(files(&fs).await, [(FILE_NAME.into(), left.to_vec())]);
    })
    .await;
}

/// Runs `test` on a new simulated filesystem.
async fn simulate<T>(test: impl AsyncFnOnce(SimFs) -> T) -> T {
    test(SimFs::new()).await
}

fn path() -> PathBuf {
    Path::new(DIR).join(FILE_NAME)
}

/// The names and the bytes of the files of [`DIR`].
async fn files(fs: &SimFs) -> Vec<(PathBuf, Vec<u8>)> {
    let dir = Path::new(DIR);
    let mut files = vec![];
    for entry in fs.list(dir).await.unwrap() {
        let bytes = read_file(fs, &dir.join(&entry.name)).await.unwrap();
        files.push((entry.name, bytes.unwrap()));
    }
    files
}

/// A [`SimFs`] whose disks fail to close, which SimFs can't make them do.
#[derive(Clone, Debug)]
struct FailingCloseFs(SimFs);

impl Fs for FailingCloseFs {
    type Disk = FailingCloseDisk;
    type Lock = <SimFs as Fs>::Lock;

    async fn create(&self, path: &Path) -> roble::Result<FailingCloseDisk> {
        self.0.create(path).await.map(FailingCloseDisk)
    }

    async fn open(&self, path: &Path, access: Access) -> roble::Result<FailingCloseDisk> {
        self.0.open(path, access).await.map(FailingCloseDisk)
    }

    async fn remove(&self, path: &Path) -> roble::Result<()> {
        self.0.remove(path).await
    }

    async fn rename(&self, from: &Path, to: &Path) -> roble::Result<()> {
        self.0.rename(from, to).await
    }

    async fn link(&self, from: &Path, to: &Path) -> roble::Result<()> {
        self.0.link(from, to).await
    }

    async fn list(&self, dir: &Path) -> roble::Result<Vec<DirEntry>> {
        self.0.list(dir).await
    }

    async fn mkdir_all(&self, dir: &Path) -> roble::Result<()> {
        self.0.mkdir_all(dir).await
    }

    async fn sync_dir(&self, dir: &Path) -> roble::Result<()> {
        self.0.sync_dir(dir).await
    }

    async fn disk_usage(&self, dir: &Path) -> roble::Result<DiskUsage> {
        self.0.disk_usage(dir).await
    }

    async fn lock(&self, path: &Path) -> roble::Result<Self::Lock> {
        self.0.lock(path).await
    }
}

/// A disk of [`FailingCloseFs`].
struct FailingCloseDisk(SimDisk);

impl Disk for FailingCloseDisk {
    type Class = <SimDisk as Disk>::Class;

    async fn len(&self) -> roble::Result<u64> {
        self.0.len().await
    }

    async fn read(
        &self,
        buf: ReadBuf,
        offset: u64,
        class: Self::Class,
    ) -> (roble::Result<()>, ReadBuf) {
        self.0.read(buf, offset, class).await
    }

    async fn write(
        &self,
        buf: WriteBuf,
        offset: u64,
        class: Self::Class,
    ) -> (roble::Result<()>, WriteBuf) {
        self.0.write(buf, offset, class).await
    }

    async fn sync(&self, class: Self::Class) -> roble::Result<()> {
        self.0.sync(class).await
    }

    async fn set_len(&self, len: u64) -> roble::Result<()> {
        self.0.set_len(len).await
    }

    async fn close(self) -> roble::Result<()> {
        Err(roble::Error::Io(io::Error::other(
            "simulated failure to close",
        )))
    }
}
