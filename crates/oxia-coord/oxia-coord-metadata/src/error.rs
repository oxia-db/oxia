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
//! The error of the metadata.

use crate::DocumentKind;

/// Why the metadata can't be read, or changed.
///
/// The name of a variant is the thing, then what went wrong with it.
#[derive(Debug, Clone, thiserror::Error)]
pub enum MetadataError {
    /// What is stored isn't the document.
    #[error("the {kind:?} isn't valid: {reason}")]
    DocumentInvalid {
        /// The document.
        kind: DocumentKind,
        /// What is wrong with it.
        reason: String,
    },
}
