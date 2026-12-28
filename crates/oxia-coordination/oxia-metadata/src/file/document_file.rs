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

//! The file of a document.

use std::cell::{Cell, RefCell};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::str;

use oxia_file::{read_file, replace_file};
use roble::{Disk, Fs, WriteBuf};

use crate::error::MetadataError;
use crate::{Document, DocumentKind, Version, Versioned};

#[cfg(test)]
#[path = "../test/file/document_file.rs"]
mod tests;

/// The file of a document, which [`Metadata`](crate::Metadata) loads and stores one call at a time.
///
/// The lock of the leadership is on the file of the status, not on its path: a store writes over the file, as
/// Go's does, for a rename would put another one there, which nobody has locked. A crash in the middle would
/// lose the document, so a store writes a copy beside the file first, which is there until the store ends.
/// Go ignores it.
#[derive(Debug)]
pub(super) struct DocumentFile<F: Fs> {
    fs: F,
    path: PathBuf,
    /// Where the copy is.
    copy_path: PathBuf,
    /// What the file last held, as far as this provider knows. Empty until it held a document.
    content: RefCell<Vec<u8>>,
    /// How many contents it held, which is the version of the last one: the file doesn't have it.
    version: Cell<u64>,
}

impl<F: Fs> DocumentFile<F> {
    pub(super) fn new(fs: F, path: PathBuf) -> Self {
        // Not a name that an operator gives to a file, such as the next configuration
        let mut copy_name = OsString::from(".");
        copy_name.push(path.file_name().unwrap_or_default());
        copy_name.push(".storing");
        DocumentFile {
            fs,
            copy_path: path.with_file_name(copy_name),
            path,
            content: RefCell::default(),
            version: Cell::new(0),
        }
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) async fn load<D: Document>(&self) -> Result<Versioned<D>, MetadataError> {
        let (content, version) = self.read(D::KIND).await?;
        let document = match version {
            Version::Missing => D::default(),
            Version::Stored(_) if D::KIND == DocumentKind::Status && is_former_status(&content) => {
                return Err(MetadataError::DocumentInvalid {
                    kind: D::KIND,
                    reason: "it is of Oxia 0.16 or before, which wrote the status under the key clusterStatus"
                        .to_owned(),
                });
            }
            Version::Stored(_) => parse(&content)?,
        };
        Ok(Versioned { document, version })
    }

    pub(super) async fn store<D: Document>(
        &self,
        document: &D,
        version: &Version,
    ) -> Result<Version, MetadataError> {
        let yaml = document.to_yaml()?.into_bytes();
        let (_, current) = self.read(D::KIND).await?;
        if current != *version {
            return Err(MetadataError::VersionOutdated(D::KIND));
        }
        let written = async {
            replace_file(&self.fs, &self.copy_path, yaml.clone()).await?;
            self.overwrite(yaml.clone()).await?;
            self.fs.remove(&self.copy_path).await
        };
        written.await.map_err(|error| self.failed(&error))?;
        Ok(self.version_of(&yaml))
    }

    /// Ends the store that a crash, or an error, cut in the middle, if there is one. Only the coordinator that
    /// leads can: the store of another one may be under way.
    pub(super) async fn recover<D: Document>(&self) -> Result<(), MetadataError> {
        let recovered = async {
            let Some(copy) = read_file(&self.fs, &self.copy_path).await? else {
                return Ok(());
            };
            let content = read_file(&self.fs, &self.path).await?.unwrap_or_default();
            // A store that was cut leaves the beginning of the copy, which may be a document too. After a
            // crash of the machine, there may be zeros in the place of what the disk didn't get. Any other
            // document is from before the store, or from a Go coordinator or an operator since
            let is_beginning = content.len() < copy.len() && copy.starts_with(&content);
            if is_beginning || parse::<D>(&content).is_err() {
                self.overwrite(copy).await?;
            }
            self.fs.remove(&self.copy_path).await
        };
        recovered.await.map_err(|error| self.failed(&error))
    }

    /// What the file holds, with its version. Nothing if there is no document yet: the lock of the leadership
    /// makes an empty file.
    async fn read(&self, kind: DocumentKind) -> Result<(Vec<u8>, Version), MetadataError> {
        let content = read_file(&self.fs, &self.path)
            .await
            .map_err(|error| self.failed(&error))?
            .unwrap_or_default();
        if !content.is_empty() {
            let version = self.version_of(&content);
            return Ok((content, version));
        }
        // Whoever saves the file empties it, or removes it, before writing the new content
        if !self.content.borrow().is_empty() {
            return Err(MetadataError::DocumentGone(kind));
        }
        Ok((content, Version::Missing))
    }

    /// The version of `content`, which the file holds now: another one if it held something else before,
    /// whoever wrote it.
    fn version_of(&self, content: &[u8]) -> Version {
        let mut last = self.content.borrow_mut();
        if *last != content {
            content.clone_into(&mut last);
            self.version.set(self.version.get() + 1);
        }
        Version::Stored(self.version.get().to_string())
    }

    /// Writes over the file, and waits until the disk has it.
    async fn overwrite(&self, yaml: Vec<u8>) -> roble::Result<()> {
        let disk = self.fs.create(&self.path).await?;
        let (written, _) = disk.write(WriteBuf::new(yaml), 0, Default::default()).await;
        written?;
        disk.sync(Default::default()).await?;
        disk.close().await
    }

    fn failed(&self, error: &roble::Error) -> MetadataError {
        MetadataError::ProviderFailed(format!("{}: {error}", self.path.display()))
    }
}

/// Whether `content` is what the file of the status held until Oxia 0.16: a JSON object that has the status, and
/// its version beside it. Neither key is of the status, so it would be read as that of a new cluster.
fn is_former_status(content: &[u8]) -> bool {
    let fields = serde_json::from_slice::<serde_json::Map<_, _>>(content);
    fields.is_ok_and(|fields| fields.contains_key("clusterStatus"))
}

/// The document that `content` is.
fn parse<D: Document>(content: &[u8]) -> Result<D, MetadataError> {
    let yaml = str::from_utf8(content).map_err(|error| MetadataError::DocumentInvalid {
        kind: D::KIND,
        reason: error.to_string(),
    })?;
    D::from_yaml(yaml)
}
