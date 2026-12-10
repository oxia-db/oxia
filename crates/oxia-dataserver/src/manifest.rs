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

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};

use roble::{Access, Disk, Fs, ReadBuf, WriteBuf};
use serde_json::{Map, Value};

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
/// It has one owner, which binds it, so it takes no lock. Go's is read by the
/// interceptors of every call of the internal port, behind an atomic pointer.
#[derive(Debug)]
pub struct Manifest<F: Fs> {
    fs: F,
    dir: PathBuf,
    /// `None` before a cluster binds the server, where Go has "".
    instance_id: Option<String>,
}

impl<F: Fs> Manifest<F> {
    /// Opens the `MANIFEST` in `dir`, the database's directory. Without one, it
    /// creates the directory and an unbound `MANIFEST`, as Go's `NewManifest`.
    pub async fn open(fs: F, dir: &Path) -> Result<Self, Error> {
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
            instance_id,
        })
    }

    /// The id of the instance that the server is bound to, or `None` before a
    /// cluster binds it.
    pub fn instance_id(&self) -> Option<&str> {
        self.instance_id.as_deref()
    }

    /// Binds the server to the instance `id`, and returns whether this call
    /// bound it: binding it to its own id again does nothing, and to another id
    /// fails with [`Error::OtherInstanceId`].
    ///
    /// The server stays unbound if the write fails, even when only the sync of
    /// the directory failed, and the new `MANIFEST` is in place, as in Go.
    pub async fn set_instance_id(&mut self, id: &str) -> Result<bool, Error> {
        if id.is_empty() {
            return Err(Error::EmptyInstanceId);
        }
        match &self.instance_id {
            None => {
                write(&self.fs, &self.dir, Some(id)).await?;
                self.instance_id = Some(id.to_owned());
                Ok(true)
            }
            Some(bound) if bound == id => Ok(false),
            Some(bound) => Err(Error::OtherInstanceId {
                id: id.to_owned(),
                bound: bound.clone(),
            }),
        }
    }
}

/// The id of the instance in the `MANIFEST` in `dir`, as Go's `ReadInstanceID`
/// reads it: `None` without a `MANIFEST`, which it doesn't create, or before a
/// cluster binds the server.
pub async fn read_instance_id<F: Fs>(fs: &F, dir: &Path) -> Result<Option<String>, Error> {
    Ok(read(fs, &dir.join(FILE_NAME)).await?.flatten())
}

/// The instance id in the `MANIFEST` at `path`, or `None` if there is no file.
async fn read<F: Fs>(fs: &F, path: &Path) -> Result<Option<Option<String>>, Error> {
    let read_error = |source| Error::Read {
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
    let instance_id = decode(&json.map_err(read_error)?).map_err(|source| Error::Decode {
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
/// missing, `null` or empty. Fields it doesn't know are ignored, and of a field
/// that comes twice, the last wins.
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
    // Read as an object first: serde would also take the field from an array,
    // which Go refuses
    let Some(mut document) = serde_json::from_slice::<Option<Map<String, Value>>>(json)? else {
        return Ok(None);
    };
    if let Some(key) = document
        .keys()
        .find(|key| is_instance_id_in_another_case(key))
    {
        return Err(serde::de::Error::custom(format!(
            "the field {key:?} is {INSTANCE_ID:?} in another case, which Go reads as it"
        )));
    }
    let instance_id = match document.remove(INSTANCE_ID) {
        Some(value) => serde_json::from_value::<Option<String>>(value)?,
        None => None,
    };
    Ok(instance_id.filter(|id| !id.is_empty()))
}

/// Whether Go's decoder takes `key`, which isn't `instance_id`, for it: it
/// matches the names of fields by Unicode's simple case folding, which for this
/// name is any case of its letters, and 'ſ' (U+017F) for its 's'.
fn is_instance_id_in_another_case(key: &str) -> bool {
    key != INSTANCE_ID
        && key.chars().count() == INSTANCE_ID.len()
        && key
            .chars()
            .zip(INSTANCE_ID.chars())
            .all(|(k, c)| k.eq_ignore_ascii_case(&c) || (k == 'ſ' && c == 's'))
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
async fn write<F: Fs>(fs: &F, dir: &Path, instance_id: Option<&str>) -> Result<(), Error> {
    let path = dir.join(FILE_NAME);
    replace(fs, dir, &path, encode(instance_id))
        .await
        .map_err(|source| Error::Write { path, source })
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
#[derive(Debug)]
pub enum Error {
    /// The `MANIFEST` couldn't be read.
    Read {
        /// The `MANIFEST`.
        path: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// The `MANIFEST` isn't the JSON of its document.
    Decode {
        /// The `MANIFEST`.
        path: PathBuf,
        /// Why.
        source: serde_json::Error,
    },
    /// The `MANIFEST` couldn't be written.
    Write {
        /// The `MANIFEST`.
        path: PathBuf,
        /// Why.
        source: roble::Error,
    },
    /// An empty instance id, which binds nothing.
    EmptyInstanceId,
    /// The server is bound to another instance: Go's `ErrFailedPrecondition`,
    /// which `Handshake` answers with `MISMATCH`.
    OtherInstanceId {
        /// The id it was asked to bind.
        id: String,
        /// The id it is bound to.
        bound: String,
    },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Read { path, source } => {
                write!(f, "failed to read {}: {source}", path.display())
            }
            Error::Decode { path, source } => {
                write!(f, "failed to decode {}: {source}", path.display())
            }
            Error::Write { path, source } => {
                write!(f, "failed to write {}: {source}", path.display())
            }
            Error::EmptyInstanceId => f.write_str("instance id must not be empty"),
            Error::OtherInstanceId { id, bound } => {
                write!(
                    f,
                    "failed precondition: instance id {id:?}, bound to {bound:?}"
                )
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Read { source, .. } | Error::Write { source, .. } => Some(source),
            Error::Decode { source, .. } => Some(source),
            Error::EmptyInstanceId | Error::OtherInstanceId { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests;
