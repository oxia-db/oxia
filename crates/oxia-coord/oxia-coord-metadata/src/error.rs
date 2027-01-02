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

use oxia_proto::ConfigurationInvalid;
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
    /// A change would leave a configuration that can't be used.
    #[error(transparent)]
    ConfigurationInvalid(#[from] ConfigurationInvalid),
    /// There is a namespace of this name already.
    #[error("namespace {0:?} already exists")]
    NamespaceExists(String),
    /// There is no namespace of this name.
    #[error("namespace {0:?} not found")]
    NamespaceMissing(String),
    /// A namespace has more replicas than there are data servers that take shards.
    #[error(
        "namespace {namespace:?} has replicationFactor={replication_factor} but only {data_servers} of the {configured} configured servers take shards"
    )]
    DataServersTooFew {
        /// The namespace.
        namespace: String,
        /// How many replicas it has, or would have.
        replication_factor: u32,
        /// How many data servers of the configuration take shards: all but those that left the cluster under
        /// their name.
        data_servers: usize,
        /// How many data servers the configuration has.
        configured: usize,
    },
    /// The namespace has no such shard.
    #[error("shard {id} of namespace {namespace:?} not found")]
    ShardMissing {
        /// The namespace.
        namespace: String,
        /// The id of the shard.
        id: i64,
    },
    /// There is a data server of this name already.
    #[error("data server {0:?} already exists")]
    DataServerExists(String),
    /// A data server of this name left, and its name is still taken.
    #[error("data server {name:?} already exists: it is {state:?}")]
    DataServerLeft {
        /// The name of the data server.
        name: String,
        /// Whether it still drains.
        state: DataServerState,
    },
    /// There is no data server of this name.
    #[error("data server {0:?} not found")]
    DataServerMissing(String),
    /// The data server is known by its internal address, which can't change.
    #[error(
        "data server {0:?} has no name: set one in the configuration before changing its internal address"
    )]
    DataServerUnnamed(String),
    /// A namespace needs the data server for its replicas.
    #[error(
        "cannot delete data server {name:?} because namespace {namespace:?} replicationFactor={replication_factor} exceeds remaining data servers={remaining}"
    )]
    DataServerNeeded {
        /// The name of the data server.
        name: String,
        /// The namespace.
        namespace: String,
        /// How many replicas it has.
        replication_factor: u32,
        /// How many data servers there would be.
        remaining: usize,
    },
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
