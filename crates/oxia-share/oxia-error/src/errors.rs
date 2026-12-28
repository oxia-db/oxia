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

//! Oxia's errors, as Go's `common/constant/errors.go`. The status of each has
//! its code, and a `google.rpc.ErrorInfo` of the domain `oxia.io` with its
//! reason, which the clients act on, and the hint of the leader, of a shard or
//! of the coordinators (docs/rust/4-compatibility.md §1).
//!
//! The servers answer with these statuses, and read those of the data servers
//! that they call. Go's `IsRetryable` and the getter of the hint of a shard are
//! the clients'.

use buffa::Message;
use buffa_types::google::protobuf::Any;
use oxia_proto::google::rpc::ErrorInfo;

use crate::{Code, Status};

#[cfg(test)]
#[path = "test/errors.rs"]
mod tests;

/// The domain of the `ErrorInfo` of Oxia's errors.
const DOMAIN: &str = "oxia.io";

/// The key of the address of the coordinator that leads, in the metadata of an
/// `ErrorInfo`: Go's `ErrorMetadataCoordinatorLeader`.
const COORDINATOR_LEADER: &str = "coordinator-leader";

/// One of Oxia's protocol errors, as Go's `ErrXxx` of `common/constant`: the
/// errors that a client tells apart, by the reason in the status of a call.
/// Their text, and the code and the reason of their status, are Go's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ProtocolError {
    /// `ErrAborted`.
    #[error("oxia: operation was aborted")]
    Aborted,
    /// `ErrInvalidSessionTimeout`.
    #[error("oxia: invalid session timeout")]
    InvalidSessionTimeout,
    /// `ErrSessionNotFound`.
    #[error("oxia: session not found")]
    SessionNotFound,
    /// `ErrNamespaceNotFound`.
    #[error("oxia: namespace not found")]
    NamespaceNotFound,
    /// `ErrShardNotFound`.
    #[error("oxia: shard not found")]
    ShardNotFound,
    /// `ErrInvalidTerm`.
    #[error("oxia: invalid term")]
    InvalidTerm,
    /// `ErrInvalidStatus`.
    #[error("oxia: invalid status")]
    InvalidStatus,
    /// `ErrNotificationsNotEnabled`.
    #[error("oxia: notifications not enabled on namespace")]
    NotificationsNotEnabled,
    /// `ErrNodeIsNotMember`.
    #[error("oxia: node is not a member")]
    NodeIsNotMember,
    /// `ErrNodeIsNotLeader`.
    #[error("oxia: node is not leader")]
    NodeIsNotLeader,
    /// `ErrNotInitialized`.
    #[error("oxia: server not initialized yet")]
    NotInitialized,
    /// `ErrResourceConflict`.
    #[error("oxia: resource conflict")]
    ResourceConflict,
    /// `ErrResourceUnavailable`.
    #[error("oxia: resource unavailable")]
    ResourceUnavailable,
    /// `ErrUnsupportedFeatures`.
    #[error("oxia: unsupported features")]
    UnsupportedFeatures,
}

impl ProtocolError {
    const ALL: [ProtocolError; 14] = [
        ProtocolError::Aborted,
        ProtocolError::InvalidSessionTimeout,
        ProtocolError::SessionNotFound,
        ProtocolError::NamespaceNotFound,
        ProtocolError::ShardNotFound,
        ProtocolError::InvalidTerm,
        ProtocolError::InvalidStatus,
        ProtocolError::NotificationsNotEnabled,
        ProtocolError::NodeIsNotMember,
        ProtocolError::NodeIsNotLeader,
        ProtocolError::NotInitialized,
        ProtocolError::ResourceConflict,
        ProtocolError::ResourceUnavailable,
        ProtocolError::UnsupportedFeatures,
    ];

    /// The status of an error that is this one, or wraps it, whose text is
    /// `message`, as Go's `IntoGrpcStatusError` gives it: this error's code,
    /// and an `ErrorInfo` with its reason and the leader's hint, if any.
    pub fn status(self, message: impl Into<String>, leader_hint: Option<LeaderHint<'_>>) -> Status {
        let mut info = ErrorInfo {
            reason: self.reason().to_owned(),
            domain: DOMAIN.to_owned(),
            ..Default::default()
        };
        match leader_hint {
            Some(LeaderHint::Shard { shard, leader }) if !leader.is_empty() => {
                info.metadata.insert("shard".to_owned(), shard.to_string());
                info.metadata.insert("leader".to_owned(), leader.to_owned());
            }
            Some(LeaderHint::Coordinator { leader }) if !leader.is_empty() => {
                info.metadata
                    .insert(COORDINATOR_LEADER.to_owned(), leader.to_owned());
            }
            _ => {}
        }
        let detail = Any {
            type_url: ErrorInfo::TYPE_URL.to_owned(),
            value: info.encode_to_bytes(),
            ..Default::default()
        };
        write_details(self.code(), &message.into(), vec![detail])
    }

    /// The error that `status` is, as Go's `FromGrpcError` reads it: the reason
    /// of the first `ErrorInfo` of Oxia's in its details. None if it has none,
    /// or if that one's reason is none of these errors', as `UNKNOWN` is.
    #[must_use]
    pub fn from_status(status: &Status) -> Option<ProtocolError> {
        let info = read_error_info(status)?;
        ProtocolError::ALL
            .into_iter()
            .find(|error| error.reason() == info.reason)
    }

    fn code(self) -> Code {
        match self {
            ProtocolError::Aborted
            | ProtocolError::NodeIsNotMember
            | ProtocolError::NodeIsNotLeader => Code::Aborted,
            ProtocolError::InvalidSessionTimeout => Code::InvalidArgument,
            ProtocolError::SessionNotFound
            | ProtocolError::NamespaceNotFound
            | ProtocolError::ShardNotFound => Code::NotFound,
            ProtocolError::InvalidTerm
            | ProtocolError::InvalidStatus
            | ProtocolError::NotificationsNotEnabled
            | ProtocolError::ResourceConflict
            | ProtocolError::UnsupportedFeatures => Code::FailedPrecondition,
            ProtocolError::NotInitialized | ProtocolError::ResourceUnavailable => Code::Unavailable,
        }
    }

    fn reason(self) -> &'static str {
        match self {
            ProtocolError::Aborted => "ABORTED",
            ProtocolError::InvalidSessionTimeout => "INVALID_SESSION_TIMEOUT",
            ProtocolError::SessionNotFound => "SESSION_NOT_FOUND",
            ProtocolError::NamespaceNotFound => "NAMESPACE_NOT_FOUND",
            ProtocolError::ShardNotFound => "SHARD_NOT_FOUND",
            ProtocolError::InvalidTerm => "INVALID_TERM",
            ProtocolError::InvalidStatus => "INVALID_STATUS",
            ProtocolError::NotificationsNotEnabled => "NOTIFICATIONS_NOT_ENABLED",
            ProtocolError::NodeIsNotMember => "NODE_IS_NOT_MEMBER",
            ProtocolError::NodeIsNotLeader => "NODE_IS_NOT_LEADER",
            ProtocolError::NotInitialized => "NOT_INITIALIZED",
            ProtocolError::ResourceConflict => "RESOURCE_CONFLICT",
            ProtocolError::ResourceUnavailable => "RESOURCE_UNAVAILABLE",
            ProtocolError::UnsupportedFeatures => "UNSUPPORTED_FEATURES",
        }
    }
}

/// The status of the error, with its own text.
impl From<ProtocolError> for Status {
    fn from(error: ProtocolError) -> Self {
        error.status(error.to_string(), None)
    }
}

/// The leader that a status tells the client to go to. The status carries no hint
/// when its address is empty, as when nobody knows who leads.
#[derive(Debug, Clone, Copy)]
pub enum LeaderHint<'a> {
    /// The leader of a shard, as Go's `WithLeaderHint`.
    Shard {
        /// The shard.
        shard: i64,
        /// The address of its leader, as the assignments name it.
        leader: &'a str,
    },
    /// The coordinator that leads, as Go's `WithCoordinatorLeaderHint`.
    Coordinator {
        /// Its address.
        leader: &'a str,
    },
}

/// The address of the coordinator that leads, if `status` names it, as Go's
/// `GetCoordinatorLeaderHint` reads the [hint](LeaderHint::Coordinator) of one that doesn't.
#[must_use]
pub fn coordinator_leader(status: &Status) -> Option<String> {
    let leader = read_error_info(status)?
        .metadata
        .remove(COORDINATOR_LEADER)?;
    (!leader.is_empty()).then_some(leader)
}

/// The first `ErrorInfo` of Oxia's in the details of `status`.
fn read_error_info(status: &Status) -> Option<ErrorInfo> {
    let details = read_details(status);
    let mut infos = details.iter().filter_map(error_info);
    infos.find(|info| info.domain == DOMAIN)
}

/// The details of `status`, from the `google.rpc.Status` of the same code that
/// carries them. Others are left out, as grpc-go leaves them out.
fn read_details(status: &Status) -> Vec<Any> {
    match oxia_proto::google::rpc::Status::decode_from_slice(status.details()) {
        Ok(proto) if proto.code == status.code() as i32 => proto.details,
        _ => Vec::new(),
    }
}

/// The status of `code` and `message` with `details`, in a `google.rpc.Status`,
/// as grpc-go writes them in its trailers.
fn write_details(code: Code, message: &str, details: Vec<Any>) -> Status {
    let proto = oxia_proto::google::rpc::Status {
        code: code as i32,
        message: message.to_owned(),
        details,
        ..Default::default()
    };
    Status::with_details(code, message, proto.encode_to_bytes())
}

/// The name of `code`, as grpc-go writes it, such as in its metrics.
#[must_use]
pub fn code_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "OK",
        Code::Cancelled => "Canceled",
        Code::Unknown => "Unknown",
        Code::InvalidArgument => "InvalidArgument",
        Code::DeadlineExceeded => "DeadlineExceeded",
        Code::NotFound => "NotFound",
        Code::AlreadyExists => "AlreadyExists",
        Code::PermissionDenied => "PermissionDenied",
        Code::ResourceExhausted => "ResourceExhausted",
        Code::FailedPrecondition => "FailedPrecondition",
        Code::Aborted => "Aborted",
        Code::OutOfRange => "OutOfRange",
        Code::Unimplemented => "Unimplemented",
        Code::Internal => "Internal",
        Code::Unavailable => "Unavailable",
        Code::DataLoss => "DataLoss",
        Code::Unauthenticated => "Unauthenticated",
    }
}

/// The `ErrorInfo` in `detail`, which grpc-go recognizes by the name after the
/// last `/` of the URL of its type. None if it holds another message, or one
/// that doesn't decode.
fn error_info(detail: &Any) -> Option<ErrorInfo> {
    if type_name(&detail.type_url) != type_name(ErrorInfo::TYPE_URL) {
        return None;
    }
    ErrorInfo::decode_from_slice(&detail.value).ok()
}

/// The name of the message in the URL of a type, as Go's `FindMessageByURL`
/// takes it: what follows the last `/`.
fn type_name(url: &str) -> &str {
    url.rsplit_once('/').map_or(url, |(_, name)| name)
}
