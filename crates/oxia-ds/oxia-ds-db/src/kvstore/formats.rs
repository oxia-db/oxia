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

//! The key encoding of a store, from `kv_pebble_formats.go`: the marker, a
//! file in the store's directory that names the encoding of its keys, which
//! the store opens with when the caller doesn't ask for one, and the
//! conversion of a store to the encoding asked for.
//!
//! A conversion copies the store into `<dir>-tmp-<encoding>`, moves the store
//! to `<dir>-backup`, the copy into its place, then removes the backup, as Go
//! does, through the same names, so that either implementation finishes what
//! the other left (`docs/rust/4-compatibility.md` §2.1). Unlike Go's, each
//! rename is made durable before the next step relies on it. The next open
//! puts a backup back when the store is missing, and removes it when the store
//! is there. The installation of a snapshot replaces the store through the
//! same backup (§2.3).
//!
//! The directories are renamed as a whole, which a filesystem on disk does and
//! roble's simulated one doesn't. roble's filesystem removes no directory: a
//! removed store, backup or copy is a directory emptied of its files, which a
//! conversion takes for a missing one.
//!
//! A store without a marker is in the encoding before the markers, which Go
//! converts and roble can't read: it is refused. An upgrade to the Rust server
//! starts from 0.15 or later, whose Go server converted the store when it
//! opened it (D20).

use std::io;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::time::Instant;

use oxia_key::compare::Encoder;
use roble::{Access, Caches, Db, Disk, Fs, Options, ReadBuf, Wal, WriteBuf};

use super::{StoreEnv, remove_all};
use crate::DbError;

/// The file of the marker, in the store's directory.
pub(super) const MARKER_FILE_NAME: &str = "oxia-key-encoding-format";

/// What the creation of a store can leave as it stops: our marker, which comes first, and what roble writes before the
/// marker of the MANIFEST, its last step.
const UNFINISHED: [&str; 5] = [
    MARKER_FILE_NAME,
    "LOCK",
    "MANIFEST-000001",
    "000002.log",
    "marker.format-version.000001.016",
];

/// The records that a conversion copies in one batch.
const MAX_BATCH_COUNT: u32 = 1000;

pub(super) fn make_db_backup_path(path: &Path) -> PathBuf {
    let mut backup = path.as_os_str().to_owned();
    backup.push("-backup");
    PathBuf::from(backup)
}

fn make_swap_tmp_db_path(path: &Path, encoder: Encoder) -> PathBuf {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push("-tmp-");
    tmp.push(encoder.name());
    PathBuf::from(tmp)
}

/// The conversion of the store in `db_path` to another key encoding, as Go's
/// `pebbleDbConversion`.
pub(super) struct DbConversion<'a, F: Fs> {
    env: &'a StoreEnv<F>,
    caches: &'a Caches<F>,
    db_path: &'a Path,
    /// Where the snapshots of the shard wait to be its store.
    snapshots_dir: &'a Path,
}

impl<'a, F: Fs> DbConversion<'a, F> {
    pub(super) fn new(
        env: &'a StoreEnv<F>,
        caches: &'a Caches<F>,
        db_path: &'a Path,
        snapshots_dir: &'a Path,
    ) -> Self {
        DbConversion {
            env,
            caches,
            db_path,
            snapshots_dir,
        }
    }

    fn fs(&self) -> &F {
        &self.env.fs
    }

    fn failed(&self, step: &'static str) -> impl FnOnce(roble::Error) -> DbError + use<'_, F> {
        move |source| DbError::Conversion {
            dir: self.db_path.to_path_buf(),
            step,
            source,
        }
    }

    /// The options of the stores of a conversion: without a log, as Go's.
    fn options(&self) -> Options<F> {
        Options::new().caches(self.caches.clone()).wal(Wal::Off)
    }

    /// Puts the backup of the store back in its place when the store is
    /// missing, which is how a conversion, or the installation of a snapshot,
    /// that stopped between its two renames leaves it. It runs before
    /// [`key_encoder`], which reads the marker of the store.
    pub(super) async fn restore_backup(&self) -> Result<(), DbError> {
        let backup = make_db_backup_path(self.db_path);
        let look = async {
            Ok::<_, roble::Error>(
                !holds_files(self.fs(), self.db_path).await?
                    && holds_files(self.fs(), &backup).await?,
            )
        };
        if !look
            .await
            .map_err(self.failed("failed to look for a backup"))?
        {
            return Ok(());
        }
        tracing::info!(
            path = %self.db_path.display(),
            "Database backup found without primary database, indicating crash while it was \
             replaced"
        );
        rename_durably(self.fs(), &backup, self.db_path)
            .await
            .map_err(self.failed("failed to restore the backup"))
    }

    /// Converts the store to `desired_encoding`, unless it has no files, or
    /// its marker already names it, or names no encoding. It removes the
    /// backup of a conversion, or of the installation of a snapshot, that
    /// stopped before it did.
    pub(super) async fn check_convert_db(&self, desired_encoding: Encoder) -> Result<(), DbError> {
        let fs = self.fs();
        if !holds_files(fs, self.db_path)
            .await
            .map_err(self.failed("failed to look for the store"))?
        {
            return Ok(());
        }

        let backup = make_db_backup_path(self.db_path);
        if holds_files(fs, &backup)
            .await
            .map_err(self.failed("failed to look for a backup"))?
        {
            tracing::info!(
                path = %self.db_path.display(),
                "Database backup found alongside primary database, indicating incomplete cleanup \
                 after it was replaced"
            );
            remove_stale_backup(fs, self.snapshots_dir, self.db_path)
                .await
                .map_err(self.failed("failed to remove the backup"))?;
        }

        let Some(marker) = read_marker(fs, self.db_path)
            .await
            .map_err(self.failed("failed to read the marker"))?
        else {
            return Err(DbError::LegacyEncoding {
                dir: self.db_path.to_path_buf(),
            });
        };
        if marker == desired_encoding.name() {
            return Ok(());
        }
        match Encoder::from_name(&marker) {
            Ok(encoder) => self.convert_db(encoder, desired_encoding).await,
            Err(_) => {
                tracing::warn!(
                    path = %self.db_path.display(),
                    key_encoding_marker = marker,
                    "Found unknown encoding type. No conversion performed"
                );
                Ok(())
            }
        }
    }

    async fn convert_db(&self, old_encoder: Encoder, new_encoder: Encoder) -> Result<(), DbError> {
        let start_time = Instant::now();
        let old_db = roble::open_with(self.env, self.db_path, self.options())
            .await
            .map_err(self.failed("failed to open old database"))?;
        // The old store is closed on a failure too: a leaked one would keep its
        // lock and fail every later open of the shard
        let copied = self.copy_to_new_db(&old_db, old_encoder, new_encoder).await;
        let old_closed = old_db.close().await;
        let old_db_size = copied?;
        old_closed.map_err(self.failed("failed to close old database"))?;

        let fs = self.fs();
        let new_db_path = make_swap_tmp_db_path(self.db_path, new_encoder);
        let old_db_backup_path = make_db_backup_path(self.db_path);
        rename_durably(fs, self.db_path, &old_db_backup_path)
            .await
            .map_err(self.failed("failed to backup old database"))?;
        rename_durably(fs, &new_db_path, self.db_path)
            .await
            .map_err(self.failed("failed to rename new database"))?;
        remove_all(fs, &old_db_backup_path)
            .await
            .map_err(self.failed("failed to clean up old database backup"))?;

        let elapsed = start_time.elapsed();
        let old_db_size_mb = old_db_size as f64 / 1024.0 / 1024.0;
        tracing::info!(
            path = %self.db_path.display(),
            elapsed_time = ?elapsed,
            throughput_mbps = old_db_size_mb / elapsed.as_secs_f64(),
            "Completed conversion of db"
        );
        Ok(())
    }

    /// Copies the store into a new one, in the directory of the swap, and
    /// returns the size of the store.
    async fn copy_to_new_db(
        &self,
        old_db: &Db<F>,
        old_encoder: Encoder,
        new_encoder: Encoder,
    ) -> Result<u64, DbError> {
        let fs = self.fs();
        let old_db_size = old_db
            .disk_usage()
            .await
            .map_err(self.failed("failed to measure the old database"))?;
        tracing::info!(
            path = %self.db_path.display(),
            old_encoding_format = old_encoder.name(),
            new_encoding_format = new_encoder.name(),
            size_mb = old_db_size as f64 / 1024.0 / 1024.0,
            "Starting conversion of db"
        );

        let new_db_path = make_swap_tmp_db_path(self.db_path, new_encoder);
        if holds_files(fs, &new_db_path)
            .await
            .map_err(self.failed("failed to look for a previous temp conversion db"))?
        {
            tracing::info!(
                path = %new_db_path.display(),
                "Removing previous temp conversion db"
            );
            remove_all(fs, &new_db_path)
                .await
                .map_err(self.failed("failed to remove previous temp conversion db"))?;
        }
        create_marker(fs, &new_db_path, new_encoder)
            .await
            .map_err(self.failed("failed to create the marker of the new database"))?;

        let new_db = roble::open_with(
            self.env,
            &new_db_path,
            self.options().create_if_missing(true),
        )
        .await
        .map_err(self.failed("failed to open new database"))?;
        let copied = copy_data(old_db, old_encoder, &new_db, new_encoder).await;
        let new_closed = new_db.close().await;
        copied.map_err(self.failed("failed to copy db data"))?;
        new_closed.map_err(self.failed("failed to close new database"))?;
        Ok(old_db_size)
    }
}

/// Renames the directory `from` to `to`, and syncs the directories that hold
/// them, which makes the rename durable before the next step relies on it.
pub(super) async fn rename_durably<F: Fs>(fs: &F, from: &Path, to: &Path) -> roble::Result<()> {
    fs.rename(from, to).await?;
    fs.sync_dir(parent(to)).await?;
    if parent(from) != parent(to) {
        fs.sync_dir(parent(from)).await?;
    }
    Ok(())
}

/// Makes sure that the store `db_path` is there for good. What replaced the one
/// before can have died between its rename and the syncs of that: the install of a
/// snapshot, from under `snapshots_dir`, or a conversion, from beside the store.
pub(crate) async fn sync_replacement<F: Fs>(
    fs: &F,
    snapshots_dir: &Path,
    db_path: &Path,
) -> roble::Result<()> {
    fs.sync_dir(parent(db_path)).await?;
    // The shard may have had no snapshot, or a Go server that ran since removed
    // their directory
    sync_if_there(fs, snapshots_dir).await
}

async fn sync_if_there<F: Fs>(fs: &F, dir: &Path) -> roble::Result<()> {
    match fs.sync_dir(dir).await {
        Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        synced => synced,
    }
}

/// Removes the backup that a replacement of the store `db_path` left beside it
/// when it stopped, once the store is [there for good](sync_replacement). No crash
/// brings it back.
pub(super) async fn remove_stale_backup<F: Fs>(
    fs: &F,
    snapshots_dir: &Path,
    db_path: &Path,
) -> roble::Result<()> {
    sync_replacement(fs, snapshots_dir, db_path).await?;
    let backup = make_db_backup_path(db_path);
    remove_all(fs, &backup).await?;
    sync_if_there(fs, &backup).await
}

pub(super) fn parent(path: &Path) -> &Path {
    path.parent().unwrap_or(Path::new(""))
}

/// Copies the records of `from` to `to`, with their keys encoded again, in
/// batches, then flushes `to`, which keeps no log.
async fn copy_data<F: Fs>(
    from: &Db<F>,
    from_encoder: Encoder,
    to: &Db<F>,
    to_encoder: Encoder,
) -> roble::Result<()> {
    let mut it = from.range((Bound::<&[u8]>::Unbounded, Bound::Unbounded))?;
    it.first().await?;
    let mut wb = to.indexed_batch();
    let (mut key_buf, mut encoded_buf) = (Vec::new(), Vec::new());
    while it.is_valid() {
        let key = from_encoder.decode(it.key(), &mut key_buf);
        wb.put(to_encoder.encode(key, &mut encoded_buf), it.value())?;
        if wb.count() >= MAX_BATCH_COUNT {
            wb.commit().await?;
            wb = to.indexed_batch();
        }
        it.next().await?;
    }
    if !wb.is_empty() {
        wb.commit().await?;
    }
    to.flush().await?;
    Ok(())
}

/// The key encoding of the store in `dir`, as Go's `getKeyEncoder`:
/// `key_sorting`, or else the one that its marker names, and the hierarchical
/// one without a marker, as the stores before the markers have.
pub(super) async fn key_encoder<F: Fs>(
    fs: &F,
    dir: &Path,
    key_sorting: Option<Encoder>,
) -> Result<Encoder, DbError> {
    if let Some(encoder) = key_sorting {
        return Ok(encoder);
    }
    let marker = read_marker(fs, dir).await.map_err(|source| DbError::Open {
        dir: dir.to_path_buf(),
        source,
    })?;
    let Some(name) = marker else {
        return Ok(Encoder::Hierarchical);
    };
    Encoder::from_name(&name).map_err(|_| DbError::UnknownKeyEncoding {
        dir: dir.to_path_buf(),
        name,
    })
}

/// The name in the marker of the store in `dir`, or `None` if it has none.
async fn read_marker<F: Fs>(fs: &F, dir: &Path) -> roble::Result<Option<String>> {
    let disk = match fs.open(&dir.join(MARKER_FILE_NAME), Access::ReadOnly).await {
        Ok(disk) => disk,
        Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let read = read_all(&disk).await;
    let closed = disk.close().await;
    let name = read?;
    closed?;
    Ok(Some(String::from_utf8_lossy(&name).into_owned()))
}

async fn read_all<D: Disk>(disk: &D) -> roble::Result<Vec<u8>> {
    let len = disk.len().await?;
    let (read, buf) = disk
        .read(ReadBuf::with_len(len as usize), 0, D::Class::default())
        .await;
    read?;
    Ok(buf.into_vec())
}

/// Removes what is in `dir` if it is only what a creation that stopped left.
///
/// Nothing that the member confirmed is lost: the stores have no log of their own, in Go neither, so all of that is in
/// a table, and there is none. A store that has one, but has lost the marker of its MANIFEST, stays, and is refused.
pub(super) async fn remove_unfinished<F: Fs>(fs: &F, dir: &Path) -> roble::Result<()> {
    let entries = match fs.list(dir).await {
        Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        entries => entries?,
    };
    let mut names = entries.iter().map(|entry| &entry.name);
    if entries.is_empty()
        || !names.all(|name| UNFINISHED.iter().any(|left| name == Path::new(left)))
    {
        return Ok(());
    }
    tracing::info!(path = %dir.display(), "Removing a database whose creation stopped");
    remove_all(fs, dir).await
}

/// Whether the directory `dir` holds anything, which it doesn't if it doesn't
/// exist: Go's `pathExists`, for a directory that roble's filesystem can only
/// empty.
pub(super) async fn holds_files<F: Fs>(fs: &F, dir: &Path) -> roble::Result<bool> {
    match fs.list(dir).await {
        Ok(entries) => Ok(!entries.is_empty()),
        Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Marks the store in `dir` with `encoder`, unless its marker already names
/// it.
pub(super) async fn create_marker<F: Fs>(
    fs: &F,
    dir: &Path,
    encoder: Encoder,
) -> roble::Result<()> {
    fs.mkdir_all(dir).await?;
    // Leave an up-to-date marker alone: rewriting it truncates it
    if read_marker(fs, dir).await?.as_deref() == Some(encoder.name()) {
        return Ok(());
    }
    // Synced, unlike Go's: a crash could otherwise leave the marker empty, and
    // a store with an empty marker only opens with a key sorting
    let disk = fs.create(&dir.join(MARKER_FILE_NAME)).await?;
    let name = WriteBuf::new(encoder.name().as_bytes().to_vec());
    let (written, _) = disk.write(name, 0, Default::default()).await;
    let synced = match written {
        Ok(()) => disk.sync(Default::default()).await,
        Err(e) => Err(e),
    };
    let closed = disk.close().await;
    synced?;
    closed
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../test/kvstore/formats.rs"]
pub mod tests;
