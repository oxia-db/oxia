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

use oxia_proto::io::oxia::proto::v1::DataServerState;

use crate::DocumentKind;

/// Why the metadata can't be read, or changed.
///
/// The name of a variant is the thing, then what went wrong with it.
#[derive(Debug, Clone, thiserror::Error)]
pub enum MetadataError {
    /// Someone else stored the document since it was loaded, as Go's `ErrMetaBadVersion`.
    #[error("the {0:?} was stored by someone else")]
    VersionOutdated(DocumentKind),
    /// What is stored isn't the document.
    #[error("the {kind:?} isn't valid: {reason}")]
    DocumentInvalid {
        /// The document.
        kind: DocumentKind,
        /// What is wrong with it.
        reason: String,
    },
    /// The document was stored, and is gone: someone replaces it.
    #[error("the {0:?} is gone, waiting for it to be restored")]
    DocumentGone(DocumentKind),
    /// The place where the documents are doesn't answer, or refuses.
    #[error("{0}")]
    ProviderFailed(String),
    /// This coordinator doesn't lead, or no longer does.
    #[error("the coordinator doesn't lead")]
    LeadershipLost,
    /// The configuration is gone, while the status still has namespaces.
    #[error(
        "the cluster configuration is missing, but the cluster status has namespaces: restore the configuration"
    )]
    ConfigurationMissing,
    /// There is a namespace of this name already.
    #[error("namespace {0:?} already exists")]
    NamespaceExists(String),
    /// There is no namespace of this name.
    #[error("namespace {0:?} not found")]
    NamespaceMissing(String),
    /// The namespace has no such shard.
    #[error("shard {id} of namespace {namespace:?} not found")]
    ShardMissing {
        /// The namespace.
        namespace: String,
        /// The id of the shard.
        id: i64,
    },
    /// There is no data server of this name.
    #[error("data server {0:?} not found")]
    DataServerMissing(String),
    /// The status of a data server is removed once it is drained only.
    #[error("data server {name:?} is {state:?}")]
    DataServerNotDrained {
        /// The name of the data server.
        name: String,
        /// What it is.
        state: DataServerState,
    },
    /// The metadata closes.
    #[error("the metadata is closed")]
    Closed,
}
