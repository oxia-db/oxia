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

//! The `MANIFEST` of a data server, as `oxiad/dataserver/manifest` is in Go:
//! the id of the cluster's instance that the server is bound to, in the
//! database's directory. `Handshake` binds the server, and the internal port
//! refuses the calls that carry another id.
//!
//! The file is the JSON that Go writes, byte for byte, and it is replaced as
//! Go's `common/commonio` replaces it: through a temporary file, synced, then
//! renamed into place, and the directory synced.

use std::cell::OnceCell;
use std::path::{Path, PathBuf};
use std::{fmt, io};

use roble::{Access, Disk, Fs, ReadBuf, WriteBuf};
use serde::de::{self, Deserialize, Deserializer, IgnoredAny, MapAccess, Visitor};

/// The name of the file, in the database's directory.
const FILE_NAME: &str = "MANIFEST";

/// The file that a write goes through before it is renamed into place. Go's
/// has a random suffix (`os.CreateTemp`): one name is enough for the one
/// owner, and [`Fs::create`] truncates what a failed write left.
const TEMP_FILE_NAME: &str = ".MANIFEST.tmp";

/// The field of the instance id.
const INSTANCE_ID: &str = "instance_id";

/// The `MANIFEST` of a data server.
///
/// It has one owner, which binds it, one call at a time, so it takes no lock.
/// Go's is read by the interceptors of every call of the internal port, behind
/// an atomic pointer.
#[derive(Debug)]
pub struct Manifest<F: Fs> {
    fs: F,
    dir: PathBuf,
    /// Empty before a cluster binds the server, where Go has "". It never
    /// changes afterwards.
    instance_id: OnceCell<String>,
}

impl<F: Fs> Manifest<F> {
    /// Opens the `MANIFEST` in `dir`, the database's directory. Without one, it
    /// creates the directory and an unbound `MANIFEST`, as Go's `NewManifest`.
    pub async fn open(fs: F, dir: &Path) -> Result<Self, ManifestError> {
        let instance_id = match read(&fs, &dir.join(FILE_NAME)).await? {
            Some(instance_id) => instance_id,
            None => {
                write(&fs, dir, None).await?;
                None
            }
        };
        Ok(Manifest {
            fs,
            dir: dir.to_path_buf(),
            instance_id: instance_id.map(OnceCell::from).unwrap_or_default(),
        })
    }

    /// The id of the instance that the server is bound to, or `None` before a
    /// cluster binds it.
    pub fn instance_id(&self) -> Option<&str> {
        self.instance_id.get().map(String::as_str)
    }

    /// Binds the server to the instance `id`, and returns whether this call
    /// bound it: binding it to its own id again does nothing, and to another id
    /// fails with [`ManifestError::OtherInstanceId`].
    ///
    /// The server stays unbound if the write fails, even when only the sync of
    /// the directory failed, and the new `MANIFEST` is in place, as in Go.
    ///
    /// The caller waits for a call to end before the next one: two at once could
    /// leave another id in the `MANIFEST` than the one that the server has.
    pub async fn set_instance_id(&self, id: &str) -> Result<bool, ManifestError> {
        if id.is_empty() {
            return Err(ManifestError::EmptyInstanceId);
        }
        match self.instance_id.get() {
            None => {
                write(&self.fs, &self.dir, Some(id)).await?;
                let _ = self.instance_id.set(id.to_owned());
                Ok(true)
            }
            Some(bound) if bound == id => Ok(false),
            Some(bound) => Err(ManifestError::OtherInstanceId {
                id: id.to_owned(),
                bound: bound.clone(),
            }),
        }
    }
}

/// The id of the instance in the `MANIFEST` in `dir`, as Go's `ReadInstanceID`
/// reads it: `None` without a `MANIFEST`, which it doesn't create, or before a
/// cluster binds the server.
pub async fn read_instance_id<F: Fs>(fs: &F, dir: &Path) -> Result<Option<String>, ManifestError> {
    Ok(read(fs, &dir.join(FILE_NAME)).await?.flatten())
}

/// The instance id in the `MANIFEST` at `path`, or `None` if there is no file.
async fn read<F: Fs>(fs: &F, path: &Path) -> Result<Option<Option<String>>, ManifestError> {
    let read_error = |source| ManifestError::Read {
        path: path.to_path_buf(),
        source,
    };
    let disk = match fs.open(path, Access::ReadOnly).await {
        Ok(disk) => disk,
        Err(roble::Error::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(read_error(e)),
    };
    let json = read_all(&disk).await;
    // Go's os.ReadFile doesn't look at the close of a file it read either
    let _ = disk.close().await;
    let instance_id =
        decode(&json.map_err(read_error)?).map_err(|source| ManifestError::Decode {
            path: path.to_path_buf(),
            source,
        })?;
    Ok(Some(instance_id))
}

async fn read_all<D: Disk>(disk: &D) -> roble::Result<Vec<u8>> {
    let len = disk.len().await?;
    let (read, buf) = disk
        .read(ReadBuf::with_len(len as usize), 0, D::Class::default())
        .await;
    read?;
    Ok(buf.into_vec())
}

/// The instance id of the bytes of a `MANIFEST`, as Go's `json.Unmarshal` reads
/// them into its document: `None` for an empty file, `null`, or an id that is
/// missing or empty.
///
/// It refuses two things that Go reads:
/// - A field that Go takes for `instance_id` in another case, where Go binds
///   the server to its value: read as unbound, the server could be bound to
///   another cluster.
/// - A string that isn't UTF-8, or has the escape of a lone surrogate, which Go
///   reads with U+FFFD in place of the bad bytes or the escape. Go never writes
///   either.
fn decode(json: &[u8]) -> Result<Option<String>, serde_json::Error> {
    if json.is_empty() {
        return Ok(None);
    }
    let document = serde_json::from_slice::<Option<Document>>(json)?;
    Ok(document
        .and_then(|document| document.0)
        .filter(|id| !id.is_empty()))
}

/// The document of a `MANIFEST`, as Go's decoder reads its fields, in their
/// order: of an `instance_id` that comes more than once, the last string wins,
/// a `null` leaves it as it was, and any other value fails; the fields it
/// doesn't know are skipped, whatever their values.
struct Document(Option<String>);

impl<'de> Deserialize<'de> for Document {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(DocumentVisitor)
    }
}

struct DocumentVisitor;

impl<'de> Visitor<'de> for DocumentVisitor {
    type Value = Document;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut fields: A) -> Result<Document, A::Error> {
        let mut instance_id = None;
        while let Some(name) = fields.next_key::<String>()? {
            if name == INSTANCE_ID {
                if let Some(id) = fields.next_value::<Option<String>>()? {
                    instance_id = Some(id);
                }
            } else if folds_to_instance_id(&name) {
                return Err(de::Error::custom(format!(
                    "the field {name:?} is {INSTANCE_ID:?} in another case, which Go reads as it"
                )));
            } else {
                fields.next_value::<IgnoredAny>()?;
            }
        }
        Ok(Document(instance_id))
    }
}

/// Whether Go's decoder takes the field `name` for `instance_id`: it matches
/// the names of fields by Unicode's simple case folding, which for this name is
/// any case of its letters, and 'ſ' (U+017F) for its 's'.
fn folds_to_instance_id(name: &str) -> bool {
    name.chars().count() == INSTANCE_ID.len()
        && name
            .chars()
            .zip(INSTANCE_ID.chars())
            .all(|(n, c)| n.eq_ignore_ascii_case(&c) || (n == 'ſ' && c == 's'))
}

/// The bytes of the `MANIFEST` of `instance_id`, as Go's `json.Marshal` writes
/// its document: `{}` before a cluster binds the server, as the field is
/// `omitempty`.
fn encode(instance_id: Option<&str>) -> Vec<u8> {
    let Some(id) = instance_id else {
        return b"{}".to_vec();
    };
    let mut json = Vec::with_capacity(id.len() + 18);
    json.extend_from_slice(b"{\"instance_id\":\"");
    escape(id, &mut json);
    json.extend_from_slice(b"\"}");
    json
}

/// Appends `s` to `json` as Go's encoder writes a string: with the escapes that
/// JSON requires, and also with `<`, `>`, `&`, U+2028 and U+2029 escaped, which
/// Go escapes for HTML and JavaScript.
fn escape(s: &str, json: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut utf8 = [0; 4];
    for c in s.chars() {
        match c {
            '"' => json.extend_from_slice(b"\\\""),
            '\\' => json.extend_from_slice(b"\\\\"),
            '\u{8}' => json.extend_from_slice(b"\\b"),
            '\u{c}' => json.extend_from_slice(b"\\f"),
            '\n' => json.extend_from_slice(b"\\n"),
            '\r' => json.extend_from_slice(b"\\r"),
            '\t' => json.extend_from_slice(b"\\t"),
            '\0'..='\u{1f}' | '<' | '>' | '&' | '\u{2028}' | '\u{2029}' => {
                let c = c as usize;
                json.extend_from_slice(&[
                    b'\\',
                    b'u',
                    HEX[c >> 12],
                    HEX[(c >> 8) & 0xf],
                    HEX[(c >> 4) & 0xf],
                    HEX[c & 0xf],
                ]);
            }
            c => json.extend_from_slice(c.encode_utf8(&mut utf8).as_bytes()),
        }
    }
}

/// Replaces the `MANIFEST` in `dir` with the one of `instance_id`.
async fn write<F: Fs>(fs: &F, dir: &Path, instance_id: Option<&str>) -> Result<(), ManifestError> {
    let path = dir.join(FILE_NAME);
    replace(fs, dir, &path, encode(instance_id))
        .await
        .map_err(|source| ManifestError::Write { path, source })
}

/// Replaces the file at `path`, in `dir`, with `bytes`, as Go's
/// `WriteJSONToFile` does: it creates the directory, writes the bytes to a
/// temporary file and syncs it, renames it into place, and syncs the directory.
/// A failure before the rename leaves the file as it was, and removes the
/// temporary file. It returns the first error, where Go joins those of the
/// close and of the removal to it.
async fn replace<F: Fs>(fs: &F, dir: &Path, path: &Path, bytes: Vec<u8>) -> roble::Result<()> {
    fs.mkdir_all(dir).await?;
    let temp = dir.join(TEMP_FILE_NAME);
    let disk = fs.create(&temp).await?;
    let (written, _) = disk
        .write(WriteBuf::new(bytes), 0, Default::default())
        .await;
    let synced = match written {
        Ok(()) => disk.sync(Default::default()).await,
        Err(e) => Err(e),
    };
    let closed = disk.close().await;
    let renamed = match synced.and(closed) {
        Ok(()) => fs.rename(&temp, path).await,
        Err(e) => Err(e),
    };
    if let Err(e) = renamed {
        let _ = fs.remove(&temp).await;
        return Err(e);
    }
    fs.sync_dir(dir).await
}

/// Why the `MANIFEST` couldn't be read or written, or the server couldn't be
/// bound.
#[derive(Debug, thiserror::Error)]
pub enum ManifestError {
    /// The `MANIFEST` couldn't be read.
    #[error("failed to read {}: {source}", path.display())]
    Read {
        /// The `MANIFEST`.
        path: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// The `MANIFEST` isn't the JSON of its document.
    #[error("failed to decode {}: {source}", path.display())]
    Decode {
        /// The `MANIFEST`.
        path: PathBuf,
        /// Why.
        source: serde_json::Error,
    },
    /// The `MANIFEST` couldn't be written.
    #[error("failed to write {}: {source}", path.display())]
    Write {
        /// The `MANIFEST`.
        path: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// An empty instance id, which binds nothing.
    #[error("instance id must not be empty")]
    EmptyInstanceId,
    /// The server is bound to another instance: Go's `ErrFailedPrecondition`,
    /// which `Handshake` answers with `MISMATCH`.
    #[error("failed precondition: instance id {id:?}, bound to {bound:?}")]
    OtherInstanceId {
        /// The id it was asked to bind.
        id: String,
        /// The id it is bound to.
        bound: String,
    },
}

#[cfg(test)]
#[path = "test/manifest.rs"]
mod tests;
