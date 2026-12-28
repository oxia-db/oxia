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

//! The version of a document, which its provider gives it.

/// The version of a stored document, which each store changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Version {
    /// There is no document yet, as Go's `NotExists`.
    Missing,
    /// What its provider calls it, such as the `resourceVersion` of a `ConfigMap`.
    Stored(String),
}

/// A document, with the version that it had as it was loaded.
#[derive(Debug, Clone, PartialEq)]
pub struct Versioned<D> {
    /// An empty one if there is none yet.
    pub document: D,
    /// Its version.
    pub version: Version,
}
