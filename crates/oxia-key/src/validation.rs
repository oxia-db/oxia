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

/// The file a data server keeps its manifest in.
pub const KEYWORD_NAMESPACE_MANIFEST: &str = "MANIFEST";

/// The directory a data server keeps the database snapshots in.
pub const KEYWORD_NAMESPACE_SNAPSHOTS: &str = "snapshots";

/// Checks that `namespace` can name a directory of the data directory: not
/// empty, of letters, digits, `_`, `.` and `-`, starting with a letter or a
/// digit, without `..`, and not one of the reserved names, in any letter case.
pub fn validate_namespace(namespace: &str) -> Result<(), InvalidNamespace> {
    let reason = if namespace.is_empty() {
        Reason::Empty
    } else if namespace.contains("..") {
        Reason::PathTraversal
    } else if namespace.contains(['/', '\\']) {
        Reason::PathSeparator
    } else if !has_valid_characters(namespace) {
        Reason::InvalidCharacters
    } else if namespace.eq_ignore_ascii_case(KEYWORD_NAMESPACE_MANIFEST) {
        Reason::ReservedManifest
    } else if namespace.eq_ignore_ascii_case(KEYWORD_NAMESPACE_SNAPSHOTS) {
        Reason::ReservedSnapshots
    } else {
        return Ok(());
    };
    Err(InvalidNamespace {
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

/// A namespace that can't name a directory of the data directory.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{}", .reason.message(.namespace))]
pub struct InvalidNamespace {
    namespace: String,
    reason: Reason,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reason {
    Empty,
    PathTraversal,
    PathSeparator,
    InvalidCharacters,
    ReservedManifest,
    ReservedSnapshots,
}

impl Reason {
    /// The messages of the Go errors, which say what the name collides with.
    fn message(self, namespace: &str) -> String {
        match self {
            Reason::Empty => "namespace must not be empty".to_owned(),
            Reason::PathTraversal => {
                format!("namespace {namespace:?} contains invalid path traversal sequence")
            }
            Reason::PathSeparator => {
                format!("namespace {namespace:?} contains invalid path separator")
            }
            Reason::InvalidCharacters => {
                format!("namespace {namespace:?} contains invalid characters")
            }
            Reason::ReservedManifest => format!(
                "namespace {namespace:?} is reserved: it collides with the data server manifest file"
            ),
            Reason::ReservedSnapshots => format!(
                "namespace {namespace:?} is reserved: it collides with the data server snapshots \
                 directory"
            ),
        }
    }
}

/// Whether `part` is a value of a sequence key, as the data server writes it:
/// exactly 20 ASCII digits, zero-padded.
pub fn is_sequence_value(part: &[u8]) -> bool {
    part.len() == 20 && part.iter().all(u8::is_ascii_digit)
}

#[cfg(test)]
#[path = "test/validation.rs"]
mod tests;
