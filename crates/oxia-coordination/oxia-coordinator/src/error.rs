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

//! The error of the coordinator.

use grpc_compio::transport;
use oxia_error::{Code, ProtocolError, Status};
use oxia_metadata::error::MetadataError;
use oxia_rpc::error::GrpcServerError;
use oxia_scheduler::error::SchedulerError;
use oxia_tls::TlsError;
use oxia_yaml::CodecError;

use crate::feature::Features;

#[cfg(test)]
#[path = "test/error.rs"]
mod tests;

/// Why the configuration of a coordinator is refused, why the coordinator doesn't start, or fails once it does,
/// why a call to a data server fails, and why a shard, a namespace or a data server can't change.
///
/// The name of a variant is the thing, then what went wrong with it.
#[derive(Debug, thiserror::Error)]
pub enum CoordinatorError {
    /// The configuration file can't be read, or isn't the YAML of a configuration.
    #[error(transparent)]
    FileInvalid(#[from] CodecError),
    /// A key and the deprecated one that it replaces are both set, and differ.
    #[error("{key} and deprecated {deprecated} are both set with different values")]
    KeyConflict {
        /// The key.
        key: &'static str,
        /// The deprecated one.
        deprecated: &'static str,
    },
    /// The deprecated `cluster.configPath` names a `ConfigMap`, but not its namespace and its name.
    #[error("invalid cluster.configPath {0:?}, expected configmap:<namespace>/<name>")]
    ConfigPathInvalid(String),
    /// The deprecated `cluster.configPath` names a `ConfigMap`, and the provider keeps files.
    #[error(
        "the deprecated cluster.configPath must be the path of a file with the provider \"file\", not {0:?}"
    )]
    ConfigPathNotFile(String),
    /// The coordinator has no name to lead under: its configuration gives a blank one.
    #[error("metadata.name must be set")]
    NameMissing,
    /// The provider of the metadata isn't one that this coordinator has, or isn't set.
    #[error(
        "metadata.providerName must be one of \"file\", \"configmap\" or \"memory\", not {0:?}: the Rust \
         coordinator doesn't have \"raft\" yet"
    )]
    ProviderInvalid(String),
    /// The namespace of the `ConfigMap`s isn't set.
    #[error("metadata.kubernetes.namespace must be set with the provider \"configmap\"")]
    NamespaceMissing,

    /// The TLS of a port, of the metrics, or of the connections to the data servers can't be configured.
    #[error(transparent)]
    TlsInvalid(#[from] TlsError),
    /// A port can't be bound, or its TLS can't be configured.
    #[error(transparent)]
    PortFailed(#[from] GrpcServerError),
    /// The metrics can't be served.
    #[error(transparent)]
    MetricsFailed(#[from] oxia_metrics::StartError),
    /// The slot of the coordinator failed: it panicked, or it can't start, such as without the place of the
    /// metadata, or with an authentication that can't be configured.
    #[error(transparent)]
    SlotFailed(#[from] transport::Error),

    /// The data server didn't answer a call in time: it may only be slow.
    #[error("the data server didn't answer in time")]
    DeadlineExceeded,
    /// The call was cancelled, which says nothing of the health of the data server: the provider closed,
    /// or the server cut the call as it shut down. Go's callers look for `transport is closing` too, of a
    /// connection that closes before the call goes out: here, the call is made again on another one.
    #[error("the call was cancelled")]
    CallCancelled,
    /// The data server can't be reached, or the connection broke under the call, or the server says so.
    #[error("the data server is unavailable: {}", .0.message())]
    DataServerUnavailable(Status),
    /// The data server refused the call with one of the errors of the protocol.
    #[error(transparent)]
    CallRefused(#[from] ProtocolError),
    /// The data server ended a stream that the coordinator keeps open.
    #[error("the data server ended the call")]
    StreamEnded,
    /// The call failed with any other status, such as that of a method that the data server doesn't have.
    #[error("{0}")]
    CallFailed(Status),

    /// The documents can't be read or changed, or the shard isn't in them.
    #[error(transparent)]
    MetadataFailed(#[from] MetadataError),
    /// The controller of the shard closes.
    #[error("the controller of the shard is closed")]
    ShardClosed,
    /// No election of the shard is allowed, as Go's `ErrShardNotElectable`.
    #[error("the shard can't be elected: {0}")]
    ShardNotElectable(&'static str),
    /// An election, or a split, didn't fence a quorum of the members, for these reasons.
    #[error("a quorum of the members wasn't fenced: {}", join(.0))]
    QuorumMissing(Vec<CoordinatorError>),
    /// The status is in a later term than that of the election: another coordinator has elected since.
    #[error("the shard is in the term {stored} by now, and not in the term {term} of the election")]
    TermOutdated {
        /// The term of the election.
        term: i64,
        /// The one that is stored.
        stored: i64,
    },
    /// A member doesn't support these features, which may be enabled on the shard.
    #[error("a data server doesn't support the features {0:?}, which the shard may have enabled")]
    FeaturesUnsupported(Features),
    /// These features are enabled on the shard, and its new term doesn't pin all of them, as Go's
    /// `EnabledError`: the next one has to.
    #[error("the new term doesn't pin all the features {0:?}, which the shard has enabled")]
    FeaturesUnpinned(Features),
    /// The members support these features since the election has started.
    #[error("the members support the features {0:?} by now, which the new term doesn't pin")]
    FeaturesAdded(Features),
    /// The ensemble of the shard can't change now.
    #[error("the ensemble of the shard can't change yet: {0}")]
    ShardNotReady(&'static str),
    /// The shard can't be split now.
    #[error("shard {shard} {reason}")]
    ShardNotSplittable {
        /// The shard.
        shard: i64,
        /// Why, as Go's `validateSplitParent` says it.
        reason: &'static str,
    },
    /// The shard can't be split after this hash: one of its halves would be empty.
    #[error("split point {point} is outside shard's hash range [{min}, {max}]")]
    SplitPointInvalid {
        /// The hash.
        point: u32,
        /// The first hash of the shard.
        min: u32,
        /// The last one.
        max: u32,
    },
    /// The split of the shard can't take its next step now.
    #[error("the split of the shard can't go on yet: {0}")]
    SplitNotReady(&'static str),
    /// The shard has changed since a step of its split looked at it: the next one goes by what it is now.
    #[error("the shard has changed since the split looked at it")]
    SplitOutdated,
    /// The last change of the ensemble isn't finished.
    #[error("the change of the ensemble from {from:?} to {to:?} is still pending")]
    ChangePending {
        /// The member that leaves.
        from: String,
        /// The one that takes its place.
        to: String,
    },
    /// The change of the ensemble was undone: the member that it removes has entries that the others lack.
    #[error("the data server {0:?} is ahead of the new ensemble, the change is undone")]
    ChangeUndone(String),
    /// The data server isn't a member of the ensemble, or is one more than once.
    #[error("the data server {0:?} isn't a member of the ensemble")]
    MemberMissing(String),
    /// The data server is a member of the ensemble already.
    #[error("the data server {0:?} is a member of the ensemble already")]
    MemberExists(String),
    /// The data server was removed from the cluster: it takes no shard.
    #[error("the data server {0:?} was removed from the cluster")]
    DataServerLeft(String),
    /// Too few data servers can take a shard of a namespace, which isn't created.
    #[error(transparent)]
    PlacementFailed(#[from] SchedulerError),
    /// The shards of a namespace are still being deleted: it can be created again once they are gone.
    #[error("namespace {0:?} is being deleted")]
    NamespaceDeleting(String),
    /// The configuration has the data server: its drain can't be confirmed.
    #[error("data server {0:?} is in the configuration")]
    DataServerConfigured(String),
    /// The election chose another leader than the one that was asked for.
    #[error("the election chose {leader:?} over {preferred:?}, which lacks entries")]
    LeaderNotPreferred {
        /// The leader.
        leader: String,
        /// The one that was asked for.
        preferred: String,
    },
}

fn join(errors: &[CoordinatorError]) -> String {
    let errors: Vec<_> = errors.iter().map(ToString::to_string).collect();
    errors.join("; ")
}

/// The error of a call that ended with a status, as Go's `FromGrpcError` finds the errors of the
/// protocol.
impl From<Status> for CoordinatorError {
    fn from(status: Status) -> Self {
        if let Some(error) = ProtocolError::from_status(&status) {
            return CoordinatorError::CallRefused(error);
        }
        match status.code() {
            Code::DeadlineExceeded => CoordinatorError::DeadlineExceeded,
            Code::Cancelled => CoordinatorError::CallCancelled,
            Code::Unavailable => CoordinatorError::DataServerUnavailable(status),
            _ => CoordinatorError::CallFailed(status),
        }
    }
}

impl CoordinatorError {
    /// Whether a data server refused a call as it waits for its handshake, which comes soon.
    pub(crate) fn is_not_initialized(&self) -> bool {
        match self {
            CoordinatorError::CallRefused(error) => *error == ProtocolError::NotInitialized,
            CoordinatorError::QuorumMissing(errors) => errors.iter().any(Self::is_not_initialized),
            _ => false,
        }
    }
}
