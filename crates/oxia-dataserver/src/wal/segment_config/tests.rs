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

use std::{fs, io};

use oxia_runtime::{Runtime, dst};
#[cfg(not(compio_sim))]
use roble::FileFs;
use roble::sim::{SimDisk, SimFs};
use roble::{DirEntry, DiskUsage, ReadBuf, WriteBuf};

use super::*;
use crate::db::tests::Logs;
use crate::wal::ReadWriteSegment;
use crate::wal::codec::tests::{GO_LOGS_DIR, file_names};
#[cfg(not(compio_sim))]
use crate::wal::readonly_segments::tests::TempDir;

/// The directory of the tests' log.
pub(in crate::wal) const DIR: &str = "wal";

/// The codec is the one of the segment's file, newest first, or the latest
/// one for a segment that has no file.
#[test]
fn test_segment_config_new_picks_codec_of_file() {
    dst::test(|_| async move {
        let fs = SimFs::new();
        let config = SegmentConfig::try_new(&fs, Path::new(DIR), 7)
            .await
            .unwrap();
        assert_eq!(config.codec, Codec::LATEST);
        assert!(!config.exists);
        assert_eq!(config.txn_path, Path::new("wal/7.txnx"));
        assert_eq!(config.idx_path, Path::new("wal/7.idxx"));

        for codec in Codec::SUPPORTED.into_iter().rev() {
            create_file(
                &fs,
                &Path::new(DIR).join(format!("7{}", codec.txn_extension())),
                &[],
            )
            .await;
            let config = SegmentConfig::try_new(&fs, Path::new(DIR), 7)
                .await
                .unwrap();
            assert_eq!(config.codec, codec);
            assert!(config.exists);
            assert_eq!(
                config.idx_path,
                Path::new(DIR).join(format!("7{}", codec.idx_extension()))
            );
        }
    });
}

#[test]
fn test_segment_config_new_fails_when_file_cannot_be_looked_for() {
    dst::test(|_| async move {
        let fs = SimFs::new();
        fs.fail_at(1);
        let err = SegmentConfig::try_new(&fs, Path::new(DIR), 0)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .starts_with("failed to look for segment file wal:"),
            "{err}"
        );
    });
}

/// The recovery reads the segment a chunk at a time, and finds the records
/// that run across chunks, whatever their size: a record larger than a chunk
/// too. Not in the Go tests, which map the segment.
#[test]
fn test_segment_config_recover_index_across_chunks() {
    dst::test(|_| async move {
        let fs = SimFs::new();
        let sizes = [SCAN_CHUNK - 100, 300, 2 * SCAN_CHUNK, 5, SCAN_CHUNK];
        let segment_size = u32::try_from(5 * SCAN_CHUNK).unwrap();
        let rw = ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, segment_size, 0, None)
            .await
            .unwrap();
        for (i, &size) in sizes.iter().enumerate() {
            rw.append(i as i64, &vec![i as u8 + 1; size]).unwrap();
        }
        let last_crc = rw.last_crc();
        rw.flush().await.unwrap();
        drop(rw);

        let config = SegmentConfig::try_new(&fs, Path::new(DIR), 0)
            .await
            .unwrap();
        let disk = fs.open(&config.txn_path, Access::ReadOnly).await.unwrap();
        let len = disk.len().await.unwrap();
        let mut index = Vec::new();
        let recovery = config
            .recover_index(&disk, len, None, &mut index)
            .await
            .unwrap();
        assert_eq!(recovery.last_entry_offset, 4);
        assert_eq!(recovery.last_crc, last_crc);
        assert_eq!(recovery.discarded, None);
        let header = config.codec.header_size() as usize;
        let mut position = 0;
        for (i, &size) in sizes.iter().enumerate() {
            assert_eq!(position_at(&index, i) as usize, position, "record {i}");
            position += header + size;
        }
        assert_eq!(recovery.end as usize, position);
    });
}

/// A record whose length runs past the end of the file is cut short: above
/// the commit offset, the recovery discards it; at or below, it fails.
#[test]
fn test_segment_config_recover_index_record_past_file_end() {
    dst::test(|_| async move {
        let fs = SimFs::new();
        let rw = ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, 1024, 0, None)
            .await
            .unwrap();
        append_entries(&rw, 0..3);
        rw.flush().await.unwrap();
        drop(rw);
        let position = entry_position(Codec::V2, 0, 2);
        poke(
            &fs,
            Path::new("wal/0.txnx"),
            position,
            &u32::MAX.to_be_bytes(),
        )
        .await;

        let config = SegmentConfig::try_new(&fs, Path::new(DIR), 0)
            .await
            .unwrap();
        let disk = fs.open(&config.txn_path, Access::ReadOnly).await.unwrap();
        let len = disk.len().await.unwrap();
        let recovery = config
            .recover_index(&disk, len, Some(1), &mut Vec::new())
            .await
            .unwrap();
        assert_eq!(recovery.last_entry_offset, 1);
        assert!(matches!(
            recovery.discarded,
            Some(codec::CodecError::Overflow { .. })
        ));
        let err = config
            .recover_index(&disk, len, Some(2), &mut Vec::new())
            .await
            .unwrap_err();
        assert!(
            matches!(err, WalError::Recovery { ref error, .. } if error.entry_offset == 2),
            "{err}"
        );
    });
}

/// A read of the segment that fails fails the recovery.
#[test]
fn test_segment_config_recover_index_fails_when_file_cannot_be_read() {
    dst::test(|_| async move {
        let fs = SimFs::new();
        let rw = ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, 1024, 0, None)
            .await
            .unwrap();
        append_entries(&rw, 0..3);
        rw.close().await.unwrap();
        let config = SegmentConfig::try_new(&fs, Path::new(DIR), 0)
            .await
            .unwrap();
        let disk = fs.open(&config.txn_path, Access::ReadOnly).await.unwrap();
        fs.fail_at(1);
        let err = config
            .recover_index(&disk, 1025, None, &mut Vec::new())
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .starts_with("failed to read segment file wal/0.txnx"),
            "{err}"
        );
    });
}

/// The index file can't be read: the open of the segment fails, where a
/// missing or corrupted one is rebuilt.
#[test]
fn test_segment_config_read_index_fails_on_filesystem_errors() {
    dst::test(|_| async move {
        let fs = SimFs::new();
        let rw = ReadWriteSegment::open(fs.clone(), Path::new(DIR), 0, 1024, 0, None)
            .await
            .unwrap();
        append_entries(&rw, 0..3);
        rw.close().await.unwrap();
        let config = SegmentConfig::try_new(&fs, Path::new(DIR), 0)
            .await
            .unwrap();
        assert_eq!(config.read_index(&fs).await.unwrap().unwrap().len(), 12);
        // Its open, then its read
        for n in [1, 2] {
            fs.fail_at(n);
            let err = config.read_index(&fs).await.unwrap_err();
            fs.stop_failing();
            assert!(
                err.to_string()
                    .starts_with("failed to decode segment index file wal/0.idxx"),
                "{err}"
            );
        }
    });
}

/// Removing a segment's files fails when the filesystem does, whichever
/// operation it is, but a file that isn't there.
#[test]
fn test_segment_config_remove_files_fails_on_filesystem_errors() {
    dst::test(|_| async move {
        let fs = SimFs::new();
        let config = SegmentConfig::try_new(&fs, Path::new(DIR), 0)
            .await
            .unwrap();
        // Neither file is there
        config.remove_files(&fs).await.unwrap();
        for n in 1..=3 {
            fs.fail_at(n);
            let result = config.remove_files(&fs).await;
            fs.stop_failing();
            assert!(result.is_err(), "operation {n}");
        }
    });
}

#[test]
fn test_remove_file_if_exists() {
    dst::test(|_| async move {
        let fs = SimFs::new();
        fs.mkdir_all(Path::new(DIR)).await.unwrap();
        let config = SegmentConfig::try_new(&fs, Path::new(DIR), 0)
            .await
            .unwrap();
        config.remove_files(&fs).await.unwrap();

        create_file(&fs, &config.txn_path, b"txn").await;
        create_file(&fs, &config.idx_path, b"idx").await;
        assert_eq!(fs.list(Path::new(DIR)).await.unwrap().len(), 2);
        config.remove_files(&fs).await.unwrap();
        assert!(fs.list(Path::new(DIR)).await.unwrap().is_empty());
    });
}

#[cfg(not(compio_sim))]
#[test]
fn test_get_or_create_returns_stat_error() {
    let dir = TempDir::new("stat-error");
    let file = dir.0.join("file");
    fs::write(&file, []).unwrap();
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let err = SegmentConfig::try_new(&FileFs, &file, 0).await.unwrap_err();
        assert!(
            matches!(&err, WalError::Io { source: roble::Error::Io(e), .. } if e.kind() != io::ErrorKind::NotFound),
            "{err}"
        );
    });
}

#[cfg(not(compio_sim))]
#[test]
fn test_v1_write_index_fails_when_directory_is_missing() {
    check_write_index_fails_when_directory_is_missing(Codec::V1);
}

#[cfg(not(compio_sim))]
#[test]
fn test_v2_write_index_fails_when_directory_is_missing() {
    check_write_index_fails_when_directory_is_missing(Codec::V2);
}

#[cfg(not(compio_sim))]
#[test]
fn test_v1_read_index_fails_when_file_is_missing() {
    let dir = TempDir::new("missing-index");
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let config = SegmentConfig::with(&dir.0.join("0"), Codec::V1, true, 0);
        assert_eq!(config.read_index(&FileFs).await.unwrap(), None);
    });
}

#[cfg(not(compio_sim))]
#[test]
fn test_v1_read_index_fails_when_path_is_directory() {
    check_read_index_fails_when_path_is_directory(Codec::V1);
}

#[cfg(not(compio_sim))]
#[test]
fn test_v2_read_index_fails_when_path_is_directory() {
    check_read_index_fails_when_path_is_directory(Codec::V2);
}

#[cfg(not(compio_sim))]
fn check_write_index_fails_when_directory_is_missing(codec: Codec) {
    let dir = TempDir::new(&format!("write-index-{codec:?}"));
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let config = SegmentConfig::with(&dir.0.join("missing").join("0"), codec, false, 0);
        let err = config.write_index(&FileFs, &[0, 0, 0, 1]).await.unwrap_err();
        assert!(
            matches!(&err, WalError::Io { source: roble::Error::Io(e), .. } if e.kind() == io::ErrorKind::NotFound),
            "{err}"
        );
    });
}

#[cfg(not(compio_sim))]
fn check_read_index_fails_when_path_is_directory(codec: Codec) {
    let dir = TempDir::new(&format!("read-index-{codec:?}"));
    compio::runtime::Runtime::new().unwrap().block_on(async {
        let config = SegmentConfig::with(&dir.0.join("0"), codec, true, 0);
        fs::create_dir(&config.idx_path).unwrap();
        fs::write(config.idx_path.join("entry"), [0; 8]).unwrap();
        let err = config.read_index(&FileFs).await.unwrap_err();
        assert!(
            err.to_string()
                .starts_with("failed to decode segment index file"),
            "{err}"
        );
    });
}

/// How [`crash`] ends the code that it runs.
#[derive(Clone, Copy, Debug)]
pub(in crate::wal) enum Crash {
    /// The process dies (`process::kill`): its disk keeps what it wrote,
    /// synced or not.
    Process,
    /// Its machine loses power (`machine::kill`): its disk keeps only what
    /// was synced.
    PowerLoss,
}

/// Runs `body` on `fs` until it returns, in a process of its own on
/// compio-sim, then crashes it as `crash` says. What `body` returns lives
/// until the crash, which drops it with every task of the process.
///
/// Outside compio-sim, `body` runs on the current core, and the crash drops
/// what it returned, after the power loss of [`Crash::PowerLoss`].
pub(in crate::wal) async fn crash<F, Fut>(fs: &SimFs, crash: Crash, body: F)
where
    F: FnOnce(SimFs, Runtime) -> Fut + 'static,
    Fut: Future + 'static,
{
    #[cfg(not(compio_sim))]
    {
        let held = body(fs.clone(), Runtime::compio()).await;
        if let Crash::PowerLoss = crash {
            fs.crash();
        }
        drop(held);
    }
    #[cfg(compio_sim)]
    {
        use std::cell::RefCell;
        use std::rc::Rc;

        use compio_sim::lifecycle::{self, LifecycleEvent};
        use compio_sim::{machine, process};

        let (returned, has_returned) = tokio::sync::oneshot::channel();
        let start = Rc::new(RefCell::new(Some((body, returned))));
        let process = process::spawn("wal", {
            let fs = fs.clone();
            move || {
                let start = start.take();
                let fs = fs.clone();
                async move {
                    let (body, returned) = start.expect("the process boots once");
                    let _held = body(fs, Runtime::compio()).await;
                    let _ = returned.send(());
                    std::future::pending::<()>().await;
                }
            }
        });
        has_returned.await.expect("the body returns");
        match crash {
            Crash::Process => process::kill(process),
            Crash::PowerLoss => {
                let (machine, fs) = (process.machine(), fs.clone());
                lifecycle::on_event(move |event| {
                    if matches!(event, LifecycleEvent::PowerLoss(m) if *m == machine) {
                        fs.crash();
                    }
                });
                machine::kill(machine);
            }
        }
    }
}

/// Appends the entries `entry-<i>`, for `i` in `offsets`.
pub(in crate::wal) fn append_entries<F: Fs>(
    rw: &ReadWriteSegment<F>,
    offsets: std::ops::Range<i64>,
) {
    for i in offsets {
        rw.append(i, format!("entry-{i}").as_bytes()).unwrap();
    }
}

/// The payload of entry `offset`, as text.
pub(in crate::wal) async fn read_text<F: Fs>(rw: &ReadWriteSegment<F>, offset: i64) -> String {
    let mut buf = Vec::new();
    let record = rw.read(offset, &mut buf).await.unwrap();
    String::from_utf8(record.payload.to_vec()).unwrap()
}

/// The position of the record of entry `offset` in a segment from
/// `base_offset` that [`append_entries`] filled.
pub(in crate::wal) fn entry_position(codec: Codec, base_offset: i64, offset: i64) -> u32 {
    (base_offset..offset)
        .map(|i| codec.header_size() + format!("entry-{i}").len() as u32)
        .sum()
}

/// Writes `bytes` at `position` in the file `path`, as a corruption would.
pub(in crate::wal) async fn poke(fs: &SimFs, path: &Path, position: u32, bytes: &[u8]) {
    let disk = fs.open(path, Access::ReadWrite).await.unwrap();
    let (written, _) = disk
        .write(WriteBuf::new(bytes.to_vec()), u64::from(position), ())
        .await;
    written.unwrap();
    disk.sync(()).await.unwrap();
}

/// Flips the first byte of the payload of the record at `position`.
pub(in crate::wal) async fn corrupt_payload(fs: &SimFs, path: &Path, codec: Codec, position: u32) {
    let at = position + codec.header_size();
    let disk = fs.open(path, Access::ReadOnly).await.unwrap();
    let byte = read_exact(&disk, u64::from(at), 1).await.unwrap()[0];
    poke(fs, path, at, &[byte ^ 0xff]).await;
}

/// The bytes of the file `path`, as a reader sees them.
pub(in crate::wal) async fn file_bytes(fs: &SimFs, path: &Path) -> Vec<u8> {
    let disk = fs.open(path, Access::ReadOnly).await.unwrap();
    let len = disk.len().await.unwrap();
    read_exact(&disk, 0, len as u32).await.unwrap()
}

/// Creates the file `path`, holding `bytes`, and makes it durable.
pub(in crate::wal) async fn create_file(fs: &SimFs, path: &Path, bytes: &[u8]) {
    fs.mkdir_all(path.parent().unwrap()).await.unwrap();
    let disk = fs.create(path).await.unwrap();
    let (written, _) = disk.write(WriteBuf::new(bytes.to_vec()), 0, ()).await;
    written.unwrap();
    disk.sync(()).await.unwrap();
    fs.sync_dir(path.parent().unwrap()).await.unwrap();
}

/// Copies the log of the Go test of `shard` into `dir` of `fs`.
pub(in crate::wal) async fn copy_go_log(fs: &SimFs, shard: usize, dir: &Path) {
    let go_dir = Path::new(GO_LOGS_DIR).join(format!("shard-{shard}"));
    for name in file_names(&go_dir) {
        let bytes = fs::read(go_dir.join(&name)).unwrap();
        create_file(fs, &dir.join(name), &bytes).await;
    }
}

/// The lines that `run` logs about the log's segments, without their time.
pub(in crate::wal) fn capture_logs(run: impl FnOnce()) -> Vec<String> {
    // As in test_db_process_write_logs_operations_at_debug_level: with a
    // second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    logs.text()
        .lines()
        .filter(|line| line.contains(" oxia_dataserver::wal::"))
        .map(|line| line.trim_start().to_owned())
        .collect()
}

/// The text of the error that [`FaultFs`] injects.
pub(in crate::wal) const INJECTED: &str = "injected failure";

/// An operation that [`FaultFs`] fails, which [`SimFs`] can't fail alone.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(in crate::wal) enum Fault {
    /// The length of a file, which SimFs neither counts nor fails.
    Len,
    /// The close of a file, which SimFs neither counts nor fails.
    Close,
    /// The data sync of a file, which SimFs doesn't tell apart from a sync.
    SyncData,
    /// The removal of a file.
    Remove,
}

/// A [`SimFs`] whose disks of one file fail one operation, as the Go tests'
/// `faultFS` fails them.
#[derive(Clone, Debug)]
pub(in crate::wal) struct FaultFs {
    fs: SimFs,
    path: PathBuf,
    fault: Fault,
}

impl FaultFs {
    /// Fails `fault` on the disks of the file at `path`.
    pub(in crate::wal) fn new(fs: SimFs, path: &str, fault: Fault) -> Self {
        FaultFs {
            fs,
            path: PathBuf::from(path),
            fault,
        }
    }

    fn disk(&self, path: &Path, disk: SimDisk) -> FaultDisk {
        let fault = (path == self.path).then_some(self.fault);
        FaultDisk { disk, fault }
    }
}

impl Fs for FaultFs {
    type Disk = FaultDisk;
    type Lock = <SimFs as Fs>::Lock;

    async fn create(&self, path: &Path) -> roble::Result<FaultDisk> {
        let disk = self.fs.create(path).await?;
        Ok(self.disk(path, disk))
    }

    async fn open(&self, path: &Path, access: Access) -> roble::Result<FaultDisk> {
        let disk = self.fs.open(path, access).await?;
        Ok(self.disk(path, disk))
    }

    async fn remove(&self, path: &Path) -> roble::Result<()> {
        if path == self.path && self.fault == Fault::Remove {
            return Err(roble::Error::Io(io::Error::other(INJECTED)));
        }
        self.fs.remove(path).await
    }

    async fn rename(&self, from: &Path, to: &Path) -> roble::Result<()> {
        self.fs.rename(from, to).await
    }

    async fn link(&self, from: &Path, to: &Path) -> roble::Result<()> {
        self.fs.link(from, to).await
    }

    async fn list(&self, dir: &Path) -> roble::Result<Vec<DirEntry>> {
        self.fs.list(dir).await
    }

    async fn mkdir_all(&self, dir: &Path) -> roble::Result<()> {
        self.fs.mkdir_all(dir).await
    }

    async fn sync_dir(&self, dir: &Path) -> roble::Result<()> {
        self.fs.sync_dir(dir).await
    }

    async fn disk_usage(&self, dir: &Path) -> roble::Result<DiskUsage> {
        self.fs.disk_usage(dir).await
    }

    async fn lock(&self, path: &Path) -> roble::Result<Self::Lock> {
        self.fs.lock(path).await
    }
}

/// A disk of [`FaultFs`].
#[derive(Debug)]
pub(in crate::wal) struct FaultDisk {
    disk: SimDisk,
    /// The operation it fails, when its file is the one of the fault.
    fault: Option<Fault>,
}

impl Disk for FaultDisk {
    type Class = <SimDisk as Disk>::Class;

    async fn len(&self) -> roble::Result<u64> {
        if self.fault == Some(Fault::Len) {
            return Err(roble::Error::Io(io::Error::other(INJECTED)));
        }
        self.disk.len().await
    }

    async fn read(
        &self,
        buf: ReadBuf,
        offset: u64,
        class: Self::Class,
    ) -> (roble::Result<()>, ReadBuf) {
        self.disk.read(buf, offset, class).await
    }

    async fn write(
        &self,
        buf: WriteBuf,
        offset: u64,
        class: Self::Class,
    ) -> (roble::Result<()>, WriteBuf) {
        self.disk.write(buf, offset, class).await
    }

    async fn sync(&self, class: Self::Class) -> roble::Result<()> {
        self.disk.sync(class).await
    }

    async fn sync_data(&self, class: Self::Class) -> roble::Result<()> {
        if self.fault == Some(Fault::SyncData) {
            return Err(roble::Error::Io(io::Error::other(INJECTED)));
        }
        self.disk.sync_data(class).await
    }

    async fn set_len(&self, len: u64) -> roble::Result<()> {
        self.disk.set_len(len).await
    }

    async fn close(self) -> roble::Result<()> {
        let closed = self.disk.close().await;
        if self.fault == Some(Fault::Close) {
            return Err(roble::Error::Io(io::Error::other(INJECTED)));
        }
        closed
    }
}
