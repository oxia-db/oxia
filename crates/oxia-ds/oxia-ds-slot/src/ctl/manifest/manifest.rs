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

//! The file, and the instance that it binds the server to.

use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use oxia_file::{read_file, replace_file};
use roble::Fs;

use super::json::{decode, encode};
use crate::error::SlotError;

/// The name of the file, in the database's directory.
const FILE_NAME: &str = "MANIFEST";

/// What a call to bind the server to an instance found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Binding {
    /// The server was bound to none: the call bound it.
    Bound,
    /// The server was bound to this instance already.
    AlreadyBound,
}

/// The `MANIFEST` of a data server.
///
/// It has one owner, which binds it, one call at a time, so it takes no lock.
/// Go's is read by the interceptors of every call of the internal port, behind
/// an atomic pointer.
#[derive(Debug)]
pub struct Manifest<F: Fs> {
    fs: F,
    path: PathBuf,
    /// Empty before a cluster binds the server, where Go has "". It never
    /// changes afterwards. The data slots read it too.
    instance_id: Arc<OnceLock<String>>,
}

impl<F: Fs> Manifest<F> {
    /// Opens the `MANIFEST` in `dir`, the database's directory. Without one, it
    /// creates the directory and an unbound `MANIFEST`, as Go's `NewManifest`.
    ///
    /// # Errors
    ///
    /// - [`SlotError::ManifestReadFailed`]: the `MANIFEST` can't be read.
    /// - [`SlotError::ManifestInvalid`]: it isn't the JSON of its document.
    /// - [`SlotError::ManifestWriteFailed`]: there is none, and it can't be created.
    pub async fn open(fs: F, dir: &Path) -> Result<Self, SlotError> {
        let path = dir.join(FILE_NAME);
        let instance_id = match read(&fs, &path).await? {
            Some(instance_id) => instance_id,
            None => {
                write(&fs, &path, None).await?;
                None
            }
        };
        Ok(Manifest {
            fs,
            path,
            instance_id: Arc::new(instance_id.map(OnceLock::from).unwrap_or_default()),
        })
    }

    /// The id of the instance that the server is bound to, or `None` before a
    /// cluster binds it.
    pub fn instance_id(&self) -> Option<&str> {
        self.instance_id.get().map(String::as_str)
    }

    /// The value that has the id once the server is bound, for the data slots, which start from it.
    #[must_use]
    pub fn shared_instance_id(&self) -> Arc<OnceLock<String>> {
        Arc::clone(&self.instance_id)
    }

    /// Binds the server to the instance `id`, for good: binding it to its own id
    /// again does nothing.
    ///
    /// The caller waits for a call to end before the next one: two at once could
    /// leave another id in the `MANIFEST` than the one that the server has.
    ///
    /// # Errors
    ///
    /// - [`SlotError::InstanceIdEmpty`]: the id is empty.
    /// - [`SlotError::InstanceIdMismatch`]: the server is bound to another instance.
    /// - [`SlotError::ManifestWriteFailed`]: the `MANIFEST` can't be written. The server stays unbound,
    ///   even when only the sync of the directory failed, and the new `MANIFEST` is in place, as
    ///   in Go.
    pub async fn set_instance_id(&self, id: &str) -> Result<Binding, SlotError> {
        if id.is_empty() {
            return Err(SlotError::InstanceIdEmpty);
        }
        match self.instance_id.get() {
            None => {
                write(&self.fs, &self.path, Some(id)).await?;
                let _ = self.instance_id.set(id.to_owned());
                Ok(Binding::Bound)
            }
            Some(bound) if bound == id => Ok(Binding::AlreadyBound),
            Some(bound) => Err(SlotError::InstanceIdMismatch {
                id: id.to_owned(),
                bound: bound.clone(),
            }),
        }
    }
}

/// The id of the instance in the `MANIFEST` in `dir`, as Go's `ReadInstanceID`
/// reads it: `None` without a `MANIFEST`, which it doesn't create, or before a
/// cluster binds the server.
///
/// # Errors
///
/// - [`SlotError::ManifestReadFailed`]: the `MANIFEST` can't be read.
/// - [`SlotError::ManifestInvalid`]: it isn't the JSON of its document.
pub async fn read_instance_id<F: Fs>(fs: &F, dir: &Path) -> Result<Option<String>, SlotError> {
    Ok(read(fs, &dir.join(FILE_NAME)).await?.flatten())
}

/// The instance id in the `MANIFEST` at `path`, or `None` if there is no file.
async fn read<F: Fs>(fs: &F, path: &Path) -> Result<Option<Option<String>>, SlotError> {
    let json = read_file(fs, path)
        .await
        .map_err(|source| SlotError::ManifestReadFailed {
            path: path.to_path_buf(),
            source,
        })?;
    let instance_id = json.map(|json| decode(&json)).transpose();
    instance_id.map_err(|source| SlotError::ManifestInvalid {
        path: path.to_path_buf(),
        source,
    })
}

/// Replaces the `MANIFEST` at `path` with the one of `instance_id`.
async fn write<F: Fs>(fs: &F, path: &Path, instance_id: Option<&str>) -> Result<(), SlotError> {
    replace_file(fs, path, encode(instance_id))
        .await
        .map_err(|source| SlotError::ManifestWriteFailed {
            path: path.to_path_buf(),
            source,
        })
}

#[cfg(test)]
#[path = "../../test/ctl/manifest/manifest.rs"]
mod tests;
