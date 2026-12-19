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

//! The spike of the log without `mmap` (`docs/rust/implementation-plan.md`
//! §5): shards on one core, each appending to its segment and flushing it,
//! one flush in flight per shard, as a shard's log syncs.
//!
//! ```text
//! cargo run --release -p oxia-dataserver --example segment_bench -- \
//!     <dir> <shards> <payload bytes> <entries per flush> <seconds> <fsync|fdatasync|dsync>
//! ```
//!
//! Prints the entries written per second, and the latency of a flush, its
//! write and its sync, at the 50th, 99th and 99.9th percentiles. The Go
//! segment is measured the same way, by the harness in the description of the
//! pull request that added this.

#![allow(clippy::unwrap_used, reason = "tests and developer tools may panic")]
#![allow(missing_docs)]

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::{Duration, Instant};

use compio::fs::{File, OpenOptions};
use compio::io::{AsyncReadAtExt, AsyncWriteAtExt};
use oxia_dataserver::wal::ReadWriteSegment;
use roble::{Access, DirEntry, Disk, DiskUsage, FileFs, Fs, ReadBuf, WriteBuf};

const SEGMENT_SIZE: u32 = 64 * 1024 * 1024;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let [_, dir, shards, payload, batch, seconds, sync] = &args[..] else {
        eprintln!(
            "usage: segment_bench <dir> <shards> <payload bytes> <entries per flush> <seconds> <fsync|fdatasync|dsync>"
        );
        std::process::exit(2);
    };
    let config = Config {
        dir: PathBuf::from(dir),
        shards: shards.parse().unwrap(),
        payload: payload.parse().unwrap(),
        batch: batch.parse().unwrap(),
        duration: Duration::from_secs(seconds.parse().unwrap()),
    };
    compio::runtime::Runtime::new().unwrap().block_on(async {
        match sync.as_str() {
            "fsync" => run(FlushSyncFs { dsync: false }, &config).await,
            "fdatasync" => run(FileFs, &config).await,
            "dsync" => run(FlushSyncFs { dsync: true }, &config).await,
            other => panic!("unknown sync {other}"),
        }
    });
}

struct Config {
    dir: PathBuf,
    shards: usize,
    payload: usize,
    batch: usize,
    duration: Duration,
}

async fn run<F: Fs>(fs: F, config: &Config) {
    let mut segments = Vec::new();
    for shard in 0..config.shards {
        let dir = config.dir.join(format!("shard-{shard}"));
        let segment = ReadWriteSegment::open(fs.clone(), &dir, 0, SEGMENT_SIZE, 0, None)
            .await
            .unwrap();
        segment.sync_file_if_needed().await.unwrap();
        segments.push(Rc::new(segment));
    }
    let flushes = Rc::new(RefCell::new(Vec::new()));
    let start = Instant::now();
    let deadline = start + config.duration;
    let tasks: Vec<_> = segments
        .iter()
        .map(|segment| {
            let segment = segment.clone();
            let flushes = flushes.clone();
            let (payload, batch) = (vec![7u8; config.payload], config.batch);
            compio::runtime::spawn(async move {
                let mut next = 0;
                let mut entries = 0u64;
                while Instant::now() < deadline && segment.has_space((payload.len() + 12) * batch) {
                    for _ in 0..batch {
                        segment.append(next, &payload).unwrap();
                        next += 1;
                    }
                    let started = Instant::now();
                    segment.flush().await.unwrap();
                    flushes.borrow_mut().push(started.elapsed());
                    entries += batch as u64;
                }
                entries
            })
        })
        .collect();
    let mut entries = 0;
    for task in tasks {
        entries += task.await.unwrap();
    }
    let elapsed = start.elapsed();
    for segment in segments {
        Rc::into_inner(segment).unwrap().delete().await.unwrap();
    }

    let mut flushes = flushes.borrow().clone();
    flushes.sort_unstable();
    let percentile = |p: f64| {
        let i = ((flushes.len() as f64 * p) as usize).min(flushes.len() - 1);
        flushes[i].as_secs_f64() * 1e6
    };
    println!(
        "shards={} payload={} batch={} entries/s={:.0} flushes={} flush_us p50={:.0} p99={:.0} p999={:.0}",
        config.shards,
        config.payload,
        config.batch,
        entries as f64 / elapsed.as_secs_f64(),
        flushes.len(),
        percentile(0.5),
        percentile(0.99),
        percentile(0.999),
    );
}

/// roble's [`FileFs`], whose disks sync a flush with `fsync`, where `FileFs`
/// syncs it with `fdatasync`, as the Go segment's `msync` of its mapping does.
/// With `dsync`, the files are opened with `O_DSYNC`: each write is durable
/// when it returns, in one operation, and a flush has nothing left to sync.
#[derive(Clone, Debug)]
struct FlushSyncFs {
    dsync: bool,
}

#[derive(Debug)]
struct FlushSyncDisk {
    file: File,
    dsync: bool,
}

/// `O_DSYNC` on Linux.
const O_DSYNC: i32 = 0o10000;

impl Fs for FlushSyncFs {
    type Disk = FlushSyncDisk;
    type Lock = roble::FileLock;

    async fn create(&self, path: &Path) -> roble::Result<FlushSyncDisk> {
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(true);
        if self.dsync {
            options.custom_flags(O_DSYNC);
        }
        let file = options.open(path).await?;
        Ok(FlushSyncDisk {
            file,
            dsync: self.dsync,
        })
    }

    async fn open(&self, path: &Path, access: Access) -> roble::Result<FlushSyncDisk> {
        let writable = access == Access::ReadWrite;
        let mut options = OpenOptions::new();
        options.read(true).write(writable).create(writable);
        if self.dsync {
            options.custom_flags(O_DSYNC);
        }
        let file = options.open(path).await?;
        Ok(FlushSyncDisk {
            file,
            dsync: self.dsync,
        })
    }

    async fn remove(&self, path: &Path) -> roble::Result<()> {
        FileFs.remove(path).await
    }

    async fn rename(&self, from: &Path, to: &Path) -> roble::Result<()> {
        FileFs.rename(from, to).await
    }

    async fn link(&self, from: &Path, to: &Path) -> roble::Result<()> {
        FileFs.link(from, to).await
    }

    async fn list(&self, dir: &Path) -> roble::Result<Vec<DirEntry>> {
        FileFs.list(dir).await
    }

    async fn mkdir_all(&self, dir: &Path) -> roble::Result<()> {
        FileFs.mkdir_all(dir).await
    }

    async fn sync_dir(&self, dir: &Path) -> roble::Result<()> {
        FileFs.sync_dir(dir).await
    }

    async fn disk_usage(&self, dir: &Path) -> roble::Result<DiskUsage> {
        FileFs.disk_usage(dir).await
    }

    async fn lock(&self, path: &Path) -> roble::Result<roble::FileLock> {
        FileFs.lock(path).await
    }
}

impl Disk for FlushSyncDisk {
    type Class = ();

    async fn len(&self) -> roble::Result<u64> {
        Ok(self.file.metadata().await?.len())
    }

    async fn read(&self, buf: ReadBuf, offset: u64, _class: ()) -> (roble::Result<()>, ReadBuf) {
        let compio::BufResult(result, bytes) =
            self.file.read_exact_at(buf.into_vec(), offset).await;
        (result.map_err(Into::into), ReadBuf::from_vec(bytes))
    }

    async fn write(&self, buf: WriteBuf, offset: u64, _class: ()) -> (roble::Result<()>, WriteBuf) {
        let mut file = &self.file;
        let compio::BufResult(result, bytes) = file.write_all_at(buf.into_vec(), offset).await;
        (result.map_err(Into::into), WriteBuf::new(bytes))
    }

    async fn sync(&self, _class: ()) -> roble::Result<()> {
        Ok(self.file.sync_all().await?)
    }

    async fn sync_data(&self, class: ()) -> roble::Result<()> {
        if self.dsync {
            return Ok(());
        }
        self.sync(class).await
    }

    async fn set_len(&self, len: u64) -> roble::Result<()> {
        Ok(self.file.set_len(len).await?)
    }

    async fn close(self) -> roble::Result<()> {
        Ok(self.file.close().await?)
    }
}
