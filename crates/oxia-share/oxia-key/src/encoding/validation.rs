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

//! The checks of `common/validation`: of a namespace's name, and of the values
//! of a sequence key. A data server keeps a namespace's shards in a directory of
//! that name, so a name must stay inside the data directory, and not take the
//! name of what the data server keeps beside the namespaces.

use crate::error::KeyError;

/// The file a data server keeps its manifest in.
pub const KEYWORD_NAMESPACE_MANIFEST: &str = "MANIFEST";

/// The directory a data server keeps the database snapshots in.
pub const KEYWORD_NAMESPACE_SNAPSHOTS: &str = "snapshots";

/// Checks that `namespace` can name a directory of the data directory: not
/// empty, of letters, digits, `_`, `.` and `-`, starting with a letter or a
/// digit, without `..`, and not one of the reserved names, in any letter case.
///
/// # Errors
///
/// [`KeyError::InvalidNamespace`]: it can't.
pub fn validate_namespace(namespace: &str) -> Result<(), KeyError> {
    let reason = if namespace.is_empty() {
        "must not be empty"
    } else if namespace.contains("..") {
        "contains invalid path traversal sequence"
    } else if namespace.contains(['/', '\\']) {
        "contains invalid path separator"
    } else if !has_valid_characters(namespace) {
        "contains invalid characters"
    } else if namespace.eq_ignore_ascii_case(KEYWORD_NAMESPACE_MANIFEST) {
        "is reserved: it collides with the data server manifest file"
    } else if namespace.eq_ignore_ascii_case(KEYWORD_NAMESPACE_SNAPSHOTS) {
        "is reserved: it collides with the data server snapshots directory"
    } else {
        return Ok(());
    };
    Err(KeyError::InvalidNamespace {
        namespace: namespace.to_owned(),
        reason,
    })
}

/// Whether the name matches `^[a-zA-Z0-9][a-zA-Z0-9_.\-]*$`, as Go checks it.
fn has_valid_characters(namespace: &str) -> bool {
    let mut bytes = namespace.bytes();
    bytes.next().is_some_and(|b| b.is_ascii_alphanumeric())
        && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

/// Whether `part` is a value of a sequence key, as the data server writes it:
/// exactly 20 ASCII digits, zero-padded.
pub fn is_sequence_value(part: &[u8]) -> bool {
    part.len() == 20 && part.iter().all(u8::is_ascii_digit)
}

#[cfg(test)]
#[path = "../test/encoding/validation.rs"]
mod tests;
