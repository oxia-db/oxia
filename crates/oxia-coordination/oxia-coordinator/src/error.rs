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

use oxia_error::{Code, ProtocolError, Status};
use oxia_yaml::CodecError;

#[cfg(test)]
#[path = "test/error.rs"]
mod tests;

/// Why the configuration of a coordinator is refused, and why a call to a data server fails.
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
    /// The coordinator has no name to lead under: its configuration gives a blank one.
    #[error("metadata.name must be set")]
    NameMissing,
    /// The provider of the metadata isn't one that this coordinator has, or isn't set.
    #[error(
        "metadata.providerName must be one of \"configmap\", or \"memory\" for the tests, not {0:?}: the \
         Rust coordinator doesn't have \"file\" and \"raft\" yet"
    )]
    ProviderInvalid(String),
    /// The namespace of the `ConfigMap`s isn't set.
    #[error("metadata.kubernetes.namespace must be set with the provider \"configmap\"")]
    NamespaceMissing,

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
