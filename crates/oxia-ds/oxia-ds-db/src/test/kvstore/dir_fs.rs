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

//! A simulated filesystem that renames directories, for the tests that install
//! a snapshot.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::future::{Future, poll_fn};
use std::io;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use roble::sim::{SimDisk, SimFs, SimLock};
use roble::{Access, DirEntry, DiskUsage, Fs};

use crate::DbError;

/// roble's simulated filesystem, which renames files only, with the renames of
/// directories of a filesystem on disk. The rename of a directory is done or
/// not, and a crash undoes it until the directories that hold its two names are
/// synced. It replaces a directory that holds no file, for good: a crash that
/// keeps the rename brings none of its files back.
///
/// A crash loses a directory that was made, with all that it holds, until the one
/// that holds it is synced. Those at the top, such as the one of the data, stay.
///
/// The files of a renamed directory stay where they are in the simulation,
/// which is its place, as an inode is on disk. So the simulation doesn't hear
/// of the directories that are made: it would lose them by their places.
///
/// The renames are those of stores, which hold files only: that of a directory
/// that holds another, or held one, panics.
#[derive(Clone, Debug, Default)]
pub struct DirFs {
    sim: SimFs,
    names: Rc<RefCell<Names>>,
}

#[derive(Debug, Default)]
struct Names {
    /// The places of the names that a rename changed.
    places: HashMap<PathBuf, PathBuf>,
    /// The places made for the names that the renames left.
    made: usize,
    /// The renames that a crash undoes, the oldest first.
    undurable: Vec<Rename>,
    /// The directories that were made, and whether a crash keeps the name of each.
    dirs: BTreeMap<PathBuf, bool>,
}

/// The rename of a directory, with its two names before it.
#[derive(Debug)]
struct Rename {
    from: Name,
    to: Name,
    /// Those of the directories that hold its names that aren't synced since.
    unsynced: Vec<PathBuf>,
}

/// The name of a directory, with its place, and whether a crash keeps it if the
/// directory was made.
#[derive(Debug)]
struct Name {
    path: PathBuf,
    place: PathBuf,
    is_durable: Option<bool>,
}

impl Names {
    fn place(&self, path: &Path) -> PathBuf {
        let renamed = path.ancestors().find_map(|dir| {
            let place = self.places.get(dir)?;
            Some(place.join(path.strip_prefix(dir).ok()?))
        });
        renamed.unwrap_or_else(|| path.to_owned())
    }

    /// Leaves nothing under the name `path`.
    fn vacate(&mut self, path: &Path) {
        self.made += 1;
        let missing = PathBuf::from(format!("missing-{}", self.made));
        self.places.insert(path.to_owned(), missing);
    }

    /// The name `path` as it is now.
    fn name(&self, path: &Path) -> Name {
        Name {
            path: path.to_owned(),
            place: self.place(path),
            is_durable: self.dirs.get(path).copied(),
        }
    }

    fn restore(&mut self, name: Name) {
        match name.is_durable {
            Some(is_durable) => self.dirs.insert(name.path.clone(), is_durable),
            None => self.dirs.remove(&name.path),
        };
        self.places.insert(name.path, name.place);
    }

    fn rename(&mut self, from: &Path, to: &Path) {
        // The names in it would stay under its former one
        let mut known = self.dirs.keys().chain(self.places.keys());
        let inner = known.find(|dir| [from, to].iter().any(|d| dir.starts_with(d) && dir != d));
        assert_eq!(inner, None, "a renamed directory holds another");
        let (from_name, to_name) = (self.name(from), self.name(to));
        self.vacate(from);
        self.places.insert(to.to_owned(), from_name.place.clone());
        // Whether a crash keeps it is up to the rename from here on
        self.dirs.remove(from);
        self.dirs.insert(to.to_owned(), true);
        let holders = [from, to].map(|name| name.parent().unwrap().to_owned());
        self.undurable.push(Rename {
            from: from_name,
            to: to_name,
            unsynced: holders.into(),
        });
    }

    /// Undoes the renames that aren't durable, and loses the directories whose
    /// names aren't, with those in them.
    fn crash(&mut self) {
        while let Some(Rename { from, to, .. }) = self.undurable.pop() {
            self.restore(from);
            self.restore(to);
        }
        let lost = self.dirs.iter().filter(|(_, is_durable)| !**is_durable);
        let lost: Vec<_> = lost.map(|(dir, _)| dir.clone()).collect();
        for dir in &lost {
            self.places.retain(|path, _| !path.starts_with(dir));
            self.dirs.retain(|path, _| !path.starts_with(dir));
        }
        for dir in &lost {
            self.vacate(dir);
        }
    }
}

impl DirFs {
    /// As [`SimFs::ops`]. The rename of a directory counts for three: it
    /// lists the two directories.
    pub fn ops(&self) -> u64 {
        self.sim.ops()
    }

    /// As [`SimFs::fail_at`].
    pub fn fail_at(&self, n: u64) {
        self.sim.fail_at(n);
    }

    /// As [`SimFs::stop_failing`].
    pub fn stop_failing(&self) {
        self.sim.stop_failing();
    }

    /// Runs `future` up to the `n`th operation from now, and drops it there, as
    /// when its process dies. Returns its output if it ends before.
    pub async fn stop_at<T>(&self, n: u64, future: impl Future<Output = T>) -> Option<T> {
        let last = self.ops() + n - 1;
        self.sim.pause_at(n);
        let mut future = pin!(future);
        poll_fn(|cx| match future.as_mut().poll(cx) {
            Poll::Ready(output) => Poll::Ready(Some(output)),
            Poll::Pending if self.ops() >= last => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        })
        .await
    }

    /// As [`SimFs::durable`].
    pub fn durable(&self, path: &Path) -> Option<Vec<u8>> {
        self.sim.durable(&self.place(path))
    }

    /// Drops everything not made durable, as [`SimFs::crash`], the directories
    /// and their renames too.
    pub fn crash(&self) {
        self.names.borrow_mut().crash();
        self.sim.crash();
    }

    fn place(&self, path: &Path) -> PathBuf {
        self.names.borrow().place(path)
    }

    /// What `sim` `found` in the directory `dir`. It knows the directories by
    /// their files: one that was made and holds none isn't missing.
    fn found<T: Default>(&self, dir: &Path, found: roble::Result<T>) -> roble::Result<T> {
        match found {
            Err(roble::Error::Io(e))
                if e.kind() == io::ErrorKind::NotFound
                    && self.names.borrow().dirs.contains_key(dir) =>
            {
                Ok(T::default())
            }
            found => found,
        }
    }
}

impl Fs for DirFs {
    type Disk = SimDisk;
    type Lock = SimLock;

    async fn create(&self, path: &Path) -> roble::Result<SimDisk> {
        self.sim.create(&self.place(path)).await
    }

    async fn open(&self, path: &Path, access: Access) -> roble::Result<SimDisk> {
        self.sim.open(&self.place(path), access).await
    }

    async fn remove(&self, path: &Path) -> roble::Result<()> {
        self.sim.remove(&self.place(path)).await
    }

    async fn rename(&self, from: &Path, to: &Path) -> roble::Result<()> {
        let (from_place, to_place) = (self.place(from), self.place(to));
        match self.sim.rename(&from_place, &to_place).await {
            Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => {}
            renamed => return renamed,
        }
        // No file has the name: a directory has it, if one holds files
        self.sim.list(&from_place).await?;
        match self.sim.list(&to_place).await {
            Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
            Ok(_) => return Err(io::Error::from(io::ErrorKind::DirectoryNotEmpty).into()),
        }
        self.names.borrow_mut().rename(from, to);
        Ok(())
    }

    async fn link(&self, from: &Path, to: &Path) -> roble::Result<()> {
        self.sim.link(&self.place(from), &self.place(to)).await
    }

    async fn list(&self, dir: &Path) -> roble::Result<Vec<DirEntry>> {
        self.found(dir, self.sim.list(&self.place(dir)).await)
    }

    async fn mkdir_all(&self, dir: &Path) -> roble::Result<()> {
        // It makes nothing there, but counts, and can fail
        self.sim.mkdir_all(Path::new(".")).await?;
        let dirs = &mut self.names.borrow_mut().dirs;
        for dir in dir.ancestors().filter(|dir| !dir.as_os_str().is_empty()) {
            let is_top = dir.components().count() == 1;
            dirs.entry(dir.to_owned()).or_insert(is_top);
        }
        Ok(())
    }

    async fn sync_dir(&self, dir: &Path) -> roble::Result<()> {
        self.found(dir, self.sim.sync_dir(&self.place(dir)).await)?;
        let mut names = self.names.borrow_mut();
        for (made, is_durable) in &mut names.dirs {
            *is_durable |= made.parent() == Some(dir);
        }
        names.undurable.retain_mut(|rename| {
            rename.unsynced.retain(|holder| holder != dir);
            !rename.unsynced.is_empty()
        });
        Ok(())
    }

    async fn disk_usage(&self, dir: &Path) -> roble::Result<DiskUsage> {
        self.sim.disk_usage(&self.place(dir)).await
    }

    async fn lock(&self, path: &Path) -> roble::Result<SimLock> {
        self.sim.lock(&self.place(path)).await
    }
}

/// How an installation stops.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Stop {
    /// An operation of the filesystem fails.
    Failure,
    /// The process dies before the operation.
    ProcessDeath,
    /// The machine crashes before the operation, which loses what isn't synced.
    MachineCrash,
}

impl Stop {
    /// Each way.
    pub(crate) const ALL: [Self; 3] = [Stop::Failure, Stop::ProcessDeath, Stop::MachineCrash];

    /// Runs `installation`, and stops it so at its operation `n` of `fs`. Returns whether it got
    /// there, and whether it completed.
    pub(crate) async fn at(
        self,
        n: u64,
        fs: &DirFs,
        installation: impl Future<Output = Result<(), DbError>>,
    ) -> (bool, bool) {
        if self == Stop::Failure {
            let end = fs.ops() + n;
            fs.fail_at(n);
            let installed = installation.await;
            fs.stop_failing();
            let reached = fs.ops() >= end;
            assert!(reached || installed.is_ok(), "{installed:?}");
            return (reached, installed.is_ok());
        }
        let installed = fs.stop_at(n, installation).await;
        if self == Stop::MachineCrash {
            fs.crash();
        }
        let completed = installed.map(Result::unwrap).is_some();
        (!completed, completed)
    }
}

/// A crash undoes the rename of a directory until the directories of both its
/// names are synced, and either way loses the names of its files that weren't.
/// The file removed from the directory that the rename replaced comes back with
/// it only.
#[compio::test]
async fn test_dir_fs_crash_undoes_an_unsynced_rename() {
    let (old, new) = (Path::new("a/old"), Path::new("b/new"));
    for synced in [&[][..], &["a"], &["b"], &["a", "b"]] {
        let fs = DirFs::default();
        for dir in [old, new] {
            fs.mkdir_all(dir).await.unwrap();
            fs.sync_dir(dir.parent().unwrap()).await.unwrap();
        }
        for name in ["synced", "unsynced"] {
            fs.create(&old.join(name)).await.unwrap();
            if name == "synced" {
                fs.sync_dir(old).await.unwrap();
            }
        }
        fs.create(&new.join("replaced")).await.unwrap();
        fs.sync_dir(new).await.unwrap();
        fs.remove(&new.join("replaced")).await.unwrap();
        fs.rename(old, new).await.unwrap();
        assert_eq!(names(&fs, old).await, [""; 0]);
        assert_eq!(names(&fs, new).await, ["synced", "unsynced"]);
        for dir in synced {
            fs.sync_dir(Path::new(dir)).await.unwrap();
        }
        fs.crash();
        if synced == ["a", "b"] {
            assert_eq!(names(&fs, old).await, [""; 0]);
            assert_eq!(names(&fs, new).await, ["synced"]);
        } else {
            assert_eq!(names(&fs, old).await, ["synced"], "{synced:?}");
            assert_eq!(names(&fs, new).await, ["replaced"], "{synced:?}");
        }
    }
}

/// A crash loses a directory that was made, with the files that were synced in it,
/// until each of those that hold it is synced.
#[compio::test]
async fn test_dir_fs_crash_loses_an_unsynced_directory() {
    let dir = Path::new("a/b/c");
    for synced in [&[][..], &["a"], &["a/b"], &["a", "a/b"]] {
        let fs = DirFs::default();
        fs.mkdir_all(dir).await.unwrap();
        fs.create(&dir.join("file")).await.unwrap();
        fs.sync_dir(dir).await.unwrap();
        for holder in synced {
            fs.sync_dir(Path::new(holder)).await.unwrap();
        }
        fs.crash();
        let kept = if synced == ["a", "a/b"] {
            &["file"][..]
        } else {
            &[]
        };
        assert_eq!(names(&fs, dir).await, kept, "{synced:?}");
    }
}

/// As on disk, a directory that doesn't exist can't be renamed, nor one renamed
/// to a directory that holds files.
#[compio::test]
async fn test_dir_fs_rename_refuses_a_missing_or_a_full_directory() {
    let fs = DirFs::default();
    let kind = async |from: &str, to: &str| match fs.rename(Path::new(from), Path::new(to)).await {
        Err(roble::Error::Io(e)) => Some(e.kind()),
        renamed => renamed.map(|()| None).unwrap(),
    };
    fs.create(Path::new("a/file")).await.unwrap();
    fs.create(Path::new("b/file")).await.unwrap();
    assert_eq!(kind("c", "d").await, Some(io::ErrorKind::NotFound));
    assert_eq!(kind("a", "b").await, Some(io::ErrorKind::DirectoryNotEmpty));
    assert_eq!(kind("b/file", "b/other").await, None);
    fs.remove(Path::new("b/other")).await.unwrap();
    assert_eq!(kind("a", "b").await, None);
    assert_eq!(names(&fs, Path::new("b")).await, ["file"]);
}

/// A directory in a renamed one would stay under its former name, where a crash
/// that loses it wouldn't find it: the rename panics.
#[compio::test]
#[should_panic(expected = "a renamed directory holds another")]
async fn test_dir_fs_rename_refuses_a_directory_that_holds_another() {
    let fs = DirFs::default();
    fs.mkdir_all(Path::new("a/old/sub")).await.unwrap();
    fs.create(Path::new("a/old/sub/file")).await.unwrap();
    let _ = fs.rename(Path::new("a/old"), Path::new("b/new")).await;
}

/// The names of the files in `dir`: none if it isn't there.
async fn names(fs: &DirFs, dir: &Path) -> Vec<String> {
    let entries = match fs.list(dir).await {
        Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
        entries => entries.unwrap(),
    };
    entries
        .iter()
        .map(|entry| entry.name.to_string_lossy().into_owned())
        .collect()
}
