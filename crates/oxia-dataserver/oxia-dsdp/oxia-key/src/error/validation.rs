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

//! A namespace that can't name a directory of the data directory.

/// A namespace that can't name a directory of the data directory.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{}", .reason.message(.namespace))]
pub struct InvalidNamespace {
    pub(crate) namespace: String,
    pub(crate) reason: Reason,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reason {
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
