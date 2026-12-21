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

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use roble::{Access, DirEntry, Disk, DiskUsage, Fs, ReadBuf, Result, WriteBuf};
use tokio::sync::watch;

#[cfg(test)]
#[path = "test/stall.rs"]
mod tests;

/// An operation of a disk, which a [`Match`] selects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    /// [`Fs::create`].
    Create,
    /// [`Fs::open`], and [`Disk::reopen_sequential`].
    Open,
    /// [`Fs::remove`].
    Remove,
    /// [`Fs::rename`], which matches either of its paths.
    Rename,
    /// [`Fs::link`], which matches either of its paths.
    Link,
    /// [`Fs::list`].
    List,
    /// [`Fs::mkdir_all`].
    MakeDirectory,
    /// [`Fs::sync_dir`].
    SyncDirectory,
    /// [`Fs::disk_usage`].
    DiskUsage,
    /// [`Fs::lock`].
    Lock,
    /// [`Disk::len`].
    Length,
    /// [`Disk::read`].
    Read,
    /// [`Disk::write`].
    Write,
    /// [`Disk::sync`] and [`Disk::sync_data`].
    Sync,
    /// [`Disk::set_len`].
    SetLength,
    /// [`Disk::close`].
    Close,
}

/// The operations of a disk that a [`Stall`] holds: those of one
/// [`Operation`] on a path that contains a given part.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Match {
    operation: Operation,
    path: String,
}

impl Match {
    /// The operations `operation` on a path that contains `path`, e.g.
    /// `"/oxia/wal/"` or `".sst"`; the empty `path` matches every path.
    #[must_use]
    pub fn new(operation: Operation, path: impl Into<String>) -> Self {
        Match {
            operation,
            path: path.into(),
        }
    }

    fn matches(&self, operation: Operation, paths: &[&Path]) -> bool {
        self.operation == operation
            && paths
                .iter()
                .any(|path| path.to_string_lossy().contains(&self.path))
    }
}

/// A disk that holds the next operation of a [`Match`] until the test
/// releases it: a slow disk at a chosen place, which lets a test act while a
/// server waits on its disk there. Every other operation goes to `F` at once.
///
/// A handle, as roble's [`Fs`] requires: its clones share the stalls.
#[derive(Clone, Debug)]
pub struct StallFs<F> {
    fs: F,
    gates: Gates,
}

/// A file of a [`StallFs`], whose operations stall as the file system's.
#[derive(Debug)]
pub struct StallDisk<D> {
    disk: D,
    path: PathBuf,
    gates: Gates,
}

/// The stall of one operation, which [`StallFs::stall`] armed.
///
/// Dropped, it releases the operation, or disarms itself if none reached
/// it, so that a test that ends never leaves a server waiting.
#[derive(Debug)]
pub struct Stall {
    gate: Rc<Gate>,
}

/// The stalls that wait for their operation, in the order they were armed.
#[derive(Clone, Debug, Default)]
struct Gates(Rc<RefCell<Vec<Rc<Gate>>>>);

#[derive(Debug)]
struct Gate {
    matcher: Match,
    /// The path of the operation held, once one reached the stall
    reached: watch::Sender<Option<PathBuf>>,
    released: watch::Sender<bool>,
}

impl<F> StallFs<F> {
    /// A disk that stalls nothing until [`stall`](Self::stall), over `fs`.
    #[must_use]
    pub fn new(fs: F) -> Self {
        StallFs {
            fs,
            gates: Gates::default(),
        }
    }

    /// The disk that the operations go to.
    #[must_use]
    pub fn inner(&self) -> &F {
        &self.fs
    }

    /// Holds the next operation of `matcher` that no earlier stall holds,
    /// until [`Stall::release`].
    #[must_use]
    pub fn stall(&self, matcher: Match) -> Stall {
        let gate = Rc::new(Gate {
            matcher,
            reached: watch::Sender::new(None),
            released: watch::Sender::new(false),
        });
        self.gates.0.borrow_mut().push(Rc::clone(&gate));
        Stall { gate }
    }

    fn disk<D>(&self, disk: D, path: &Path) -> StallDisk<D> {
        StallDisk {
            disk,
            path: path.to_owned(),
            gates: self.gates.clone(),
        }
    }
}

impl Stall {
    /// Waits until an operation reaches the stall, and returns its path (the
    /// first of a rename's or a link's).
    pub async fn stalled(&self) -> PathBuf {
        let mut reached = self.gate.reached.subscribe();
        let path = reached
            .wait_for(Option::is_some)
            .await
            .expect("the stall keeps its gate");
        path.clone().expect("waited for a path")
    }

    /// Whether an operation reached the stall.
    #[must_use]
    pub fn is_stalled(&self) -> bool {
        self.gate.reached.borrow().is_some()
    }

    /// Lets the operation held go on, or, if none reached the stall yet,
    /// disarms it.
    pub fn release(&self) {
        self.gate.released.send_replace(true);
    }
}

impl Drop for Stall {
    fn drop(&mut self) {
        self.release();
    }
}

impl Gates {
    /// Waits, if a stall holds this operation, until it is released.
    async fn hold(&self, operation: Operation, paths: &[&Path]) {
        let gate = {
            let mut gates = self.0.borrow_mut();
            gates.retain(|gate| !*gate.released.borrow());
            let at = gates
                .iter()
                .position(|gate| gate.matcher.matches(operation, paths));
            at.map(|at| gates.remove(at))
        };
        if let Some(gate) = gate {
            gate.reached.send_replace(Some(paths[0].to_owned()));
            let mut released = gate.released.subscribe();
            // The gate is alive here, and so is its sender
            let _ = released.wait_for(|released| *released).await;
        }
    }
}

impl<F: Fs> Fs for StallFs<F> {
    type Disk = StallDisk<F::Disk>;
    type Lock = F::Lock;

    async fn create(&self, path: &Path) -> Result<Self::Disk> {
        self.gates.hold(Operation::Create, &[path]).await;
        Ok(self.disk(self.fs.create(path).await?, path))
    }

    async fn open(&self, path: &Path, access: Access) -> Result<Self::Disk> {
        self.gates.hold(Operation::Open, &[path]).await;
        Ok(self.disk(self.fs.open(path, access).await?, path))
    }

    async fn remove(&self, path: &Path) -> Result<()> {
        self.gates.hold(Operation::Remove, &[path]).await;
        self.fs.remove(path).await
    }

    async fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        self.gates.hold(Operation::Rename, &[from, to]).await;
        self.fs.rename(from, to).await
    }

    async fn link(&self, from: &Path, to: &Path) -> Result<()> {
        self.gates.hold(Operation::Link, &[from, to]).await;
        self.fs.link(from, to).await
    }

    async fn list(&self, dir: &Path) -> Result<Vec<DirEntry>> {
        self.gates.hold(Operation::List, &[dir]).await;
        self.fs.list(dir).await
    }

    async fn mkdir_all(&self, dir: &Path) -> Result<()> {
        self.gates.hold(Operation::MakeDirectory, &[dir]).await;
        self.fs.mkdir_all(dir).await
    }

    async fn sync_dir(&self, dir: &Path) -> Result<()> {
        self.gates.hold(Operation::SyncDirectory, &[dir]).await;
        self.fs.sync_dir(dir).await
    }

    async fn disk_usage(&self, dir: &Path) -> Result<DiskUsage> {
        self.gates.hold(Operation::DiskUsage, &[dir]).await;
        self.fs.disk_usage(dir).await
    }

    async fn lock(&self, path: &Path) -> Result<Self::Lock> {
        self.gates.hold(Operation::Lock, &[path]).await;
        self.fs.lock(path).await
    }
}

impl<D: Disk> Disk for StallDisk<D> {
    type Class = D::Class;

    async fn len(&self) -> Result<u64> {
        self.gates.hold(Operation::Length, &[&self.path]).await;
        self.disk.len().await
    }

    async fn read(&self, buf: ReadBuf, offset: u64, class: D::Class) -> (Result<()>, ReadBuf) {
        self.gates.hold(Operation::Read, &[&self.path]).await;
        self.disk.read(buf, offset, class).await
    }

    async fn write(&self, buf: WriteBuf, offset: u64, class: D::Class) -> (Result<()>, WriteBuf) {
        self.gates.hold(Operation::Write, &[&self.path]).await;
        self.disk.write(buf, offset, class).await
    }

    fn advise_random(&self) {
        self.disk.advise_random();
    }

    async fn reopen_sequential(&self) -> Option<Self> {
        self.gates.hold(Operation::Open, &[&self.path]).await;
        let disk = self.disk.reopen_sequential().await?;
        Some(StallDisk {
            disk,
            path: self.path.clone(),
            gates: self.gates.clone(),
        })
    }

    async fn sync(&self, class: D::Class) -> Result<()> {
        self.gates.hold(Operation::Sync, &[&self.path]).await;
        self.disk.sync(class).await
    }

    async fn sync_data(&self, class: D::Class) -> Result<()> {
        self.gates.hold(Operation::Sync, &[&self.path]).await;
        self.disk.sync_data(class).await
    }

    async fn set_len(&self, len: u64) -> Result<()> {
        self.gates.hold(Operation::SetLength, &[&self.path]).await;
        self.disk.set_len(len).await
    }

    async fn close(self) -> Result<()> {
        self.gates.hold(Operation::Close, &[&self.path]).await;
        self.disk.close().await
    }
}
