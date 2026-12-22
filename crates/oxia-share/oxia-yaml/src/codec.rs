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

//! The configuration files of the servers, from `common/codec`: YAML, read as
//! Go's yaml.v3 decoder reads it into the options.
//!
//! Go's `TryReadAndInitConf` also fills the defaults of the options, and
//! checks them: here the options of each server do it, as the data server's
//! `Options::read` does.

use std::path::{Path, PathBuf};
use std::{fs, io};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer};

#[cfg(test)]
#[path = "test/codec.rs"]
mod tests;

/// Why a configuration file couldn't be read.
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    /// The file couldn't be read.
    #[error("failed to read {}: {source}", path.display())]
    Read {
        /// The path of the file.
        path: PathBuf,
        /// What reading it failed with.
        #[source]
        source: io::Error,
    },
    /// The file isn't YAML, or has a value that its key can't take.
    #[error("failed to parse {} as YAML: {source}", path.display())]
    Parse {
        /// The path of the file.
        path: PathBuf,
        /// What parsing it failed with, boxed: it holds the place of the
        /// failure in the file, with an excerpt of it.
        #[source]
        source: Box<serde_saphyr::Error>,
    },
}

/// Reads the YAML file at `path` into options, as Go's yaml.v3 decodes one
/// into options that have no value yet. As yaml.v3 does:
/// - it ignores a key that the options don't have, and refuses one given
///   twice;
/// - it reads the first document only, and an empty file, or a null
///   document, as no value;
/// - it takes YAML 1.1's booleans, such as `yes` and `off`, merge keys, and a
///   number or a boolean where a string goes, and reads a number that starts
///   with a 0 as octal;
/// - it takes a null as no value, with [`null_as_default`] on the fields
///   that aren't an `Option`.
///
/// Unlike yaml.v3:
/// - it refuses a float where an integer goes, which yaml.v3 truncates;
/// - it refuses YAML 1.1's booleans in quotes, such as `"yes"`, which yaml.v3
///   reads as booleans. A value in quotes is a string, which a boolean or a
///   number refuses, as yaml.v3 refuses `"true"` and `"6648"`;
/// - it skips a null document that another one follows, where yaml.v3 reads
///   the null one as no value.
///
/// # Errors
///
/// If the file can't be read, or isn't YAML of the options.
pub fn read_yaml<T: DeserializeOwned + Default>(path: &Path) -> Result<T, CodecError> {
    let yaml = fs::read(path).map_err(|source| CodecError::Read {
        path: path.to_owned(),
        source,
    })?;
    let mut options = serde_saphyr::Options::default();
    options.legacy_octal_numbers = true;
    // The reader skips the null documents, and yields none for an empty file
    serde_saphyr::read_with_options(&mut yaml.as_slice(), options)
        .next()
        .unwrap_or_else(|| Ok(T::default()))
        .map_err(|source| CodecError::Parse {
            path: path.to_owned(),
            source: Box::new(source),
        })
}

/// Deserializes a value as yaml.v3 decodes a null into a field: as its zero
/// value, such as for `server:` with nothing under it, or `dir:` with no
/// value. For the fields that aren't an `Option`, which takes a null as
/// `None` already.
///
/// # Errors
///
/// If the value is neither a null nor a `T`.
pub fn null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Option::<T>::deserialize(deserializer).map(Option::unwrap_or_default)
}
