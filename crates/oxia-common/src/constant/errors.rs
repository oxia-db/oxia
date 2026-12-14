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
//! reason, which the clients act on, and the hint of a shard's leader
//! (docs/rust/4-compatibility.md §1).
//!
//! The data server answers with these statuses, and reads those of its
//! followers. Go's `IsRetryable` and the getters of the metadata are the
//! clients', and the hint of the coordinator's leader is the coordinator's.

use std::fmt;

use buffa::Message;
use buffa_types::google::protobuf::Any;
use oxia_proto::google::rpc::ErrorInfo;

use crate::rpc::grpc::{Code, Status};

#[cfg(test)]
mod tests;

/// The domain of the `ErrorInfo` of Oxia's errors.
const DOMAIN: &str = "oxia.io";

/// The reason that Go gives a gRPC status that a call passes on.
const REASON_UNKNOWN: &str = "UNKNOWN";

/// One of Oxia's errors, as Go's `ErrXxx` of `common/constant`: its text, and
/// the code and the reason of its status, are Go's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// `ErrAborted`.
    Aborted,
    /// `ErrInvalidSessionTimeout`.
    InvalidSessionTimeout,
    /// `ErrSessionNotFound`.
    SessionNotFound,
    /// `ErrNamespaceNotFound`.
    NamespaceNotFound,
    /// `ErrShardNotFound`.
    ShardNotFound,
    /// `ErrInvalidTerm`.
    InvalidTerm,
    /// `ErrInvalidStatus`.
    InvalidStatus,
    /// `ErrNotificationsNotEnabled`.
    NotificationsNotEnabled,
    /// `ErrNodeIsNotMember`.
    NodeIsNotMember,
    /// `ErrNodeIsNotLeader`.
    NodeIsNotLeader,
    /// `ErrNotInitialized`.
    NotInitialized,
    /// `ErrResourceConflict`.
    ResourceConflict,
    /// `ErrResourceUnavailable`.
    ResourceUnavailable,
    /// `ErrUnsupportedFeatures`.
    UnsupportedFeatures,
}

impl Error {
    const ALL: [Error; 14] = [
        Error::Aborted,
        Error::InvalidSessionTimeout,
        Error::SessionNotFound,
        Error::NamespaceNotFound,
        Error::ShardNotFound,
        Error::InvalidTerm,
        Error::InvalidStatus,
        Error::NotificationsNotEnabled,
        Error::NodeIsNotMember,
        Error::NodeIsNotLeader,
        Error::NotInitialized,
        Error::ResourceConflict,
        Error::ResourceUnavailable,
        Error::UnsupportedFeatures,
    ];

    /// The status of an error that is this one, or wraps it, whose text is
    /// `message`, as Go's `IntoGrpcStatusError` gives it: this error's code,
    /// and an `ErrorInfo` with its reason and the leader's hint, if any.
    pub fn status(self, message: impl Into<String>, leader_hint: Option<LeaderHint<'_>>) -> Status {
        with_error_info(
            Status::new(self.code(), message),
            self.reason(),
            leader_hint,
        )
    }

    /// The error that `status` is, as Go's `FromGrpcError` reads it: the reason
    /// of the first `ErrorInfo` of Oxia's in its details. None if it has none,
    /// or if that one's reason is none of these errors', as `UNKNOWN` is.
    pub fn from_status(status: &Status) -> Option<Error> {
        let info = status
            .details()
            .iter()
            .filter_map(error_info)
            .find(|info| info.domain == DOMAIN)?;
        Error::ALL
            .into_iter()
            .find(|error| error.reason() == info.reason)
    }

    fn code(self) -> Code {
        match self {
            Error::Aborted | Error::NodeIsNotMember | Error::NodeIsNotLeader => Code::Aborted,
            Error::InvalidSessionTimeout => Code::InvalidArgument,
            Error::SessionNotFound | Error::NamespaceNotFound | Error::ShardNotFound => {
                Code::NotFound
            }
            Error::InvalidTerm
            | Error::InvalidStatus
            | Error::NotificationsNotEnabled
            | Error::ResourceConflict
            | Error::UnsupportedFeatures => Code::FailedPrecondition,
            Error::NotInitialized | Error::ResourceUnavailable => Code::Unavailable,
        }
    }

    fn reason(self) -> &'static str {
        match self {
            Error::Aborted => "ABORTED",
            Error::InvalidSessionTimeout => "INVALID_SESSION_TIMEOUT",
            Error::SessionNotFound => "SESSION_NOT_FOUND",
            Error::NamespaceNotFound => "NAMESPACE_NOT_FOUND",
            Error::ShardNotFound => "SHARD_NOT_FOUND",
            Error::InvalidTerm => "INVALID_TERM",
            Error::InvalidStatus => "INVALID_STATUS",
            Error::NotificationsNotEnabled => "NOTIFICATIONS_NOT_ENABLED",
            Error::NodeIsNotMember => "NODE_IS_NOT_MEMBER",
            Error::NodeIsNotLeader => "NODE_IS_NOT_LEADER",
            Error::NotInitialized => "NOT_INITIALIZED",
            Error::ResourceConflict => "RESOURCE_CONFLICT",
            Error::ResourceUnavailable => "RESOURCE_UNAVAILABLE",
            Error::UnsupportedFeatures => "UNSUPPORTED_FEATURES",
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Error::Aborted => "oxia: operation was aborted",
            Error::InvalidSessionTimeout => "oxia: invalid session timeout",
            Error::SessionNotFound => "oxia: session not found",
            Error::NamespaceNotFound => "oxia: namespace not found",
            Error::ShardNotFound => "oxia: shard not found",
            Error::InvalidTerm => "oxia: invalid term",
            Error::InvalidStatus => "oxia: invalid status",
            Error::NotificationsNotEnabled => "oxia: notifications not enabled on namespace",
            Error::NodeIsNotMember => "oxia: node is not a member",
            Error::NodeIsNotLeader => "oxia: node is not leader",
            Error::NotInitialized => "oxia: server not initialized yet",
            Error::ResourceConflict => "oxia: resource conflict",
            Error::ResourceUnavailable => "oxia: resource unavailable",
            Error::UnsupportedFeatures => "oxia: unsupported features",
        })
    }
}

impl std::error::Error for Error {}

/// The status of the error, with its own text.
impl From<Error> for Status {
    fn from(error: Error) -> Self {
        error.status(error.to_string(), None)
    }
}

/// The leader of a shard, which a status tells the client to go to, as Go's
/// `WithLeaderHint`.
#[derive(Debug, Clone, Copy)]
pub struct LeaderHint<'a> {
    /// The shard.
    pub shard: i64,
    /// The address of its leader, as the assignments name it. The status
    /// carries no hint when it is empty, as when they name none.
    pub leader: &'a str,
}

/// `status` as Go's `IntoGrpcStatusError` gives a gRPC status that a call
/// passes on, such as the error of a stream: with an `ErrorInfo` of the reason
/// `UNKNOWN` after its details, unless its code is `Code::Ok`. The statuses of
/// the server's own checks, such as of a request without a shard id, have no
/// details: Go doesn't pass them through it.
pub fn with_unknown_reason(status: Status) -> Status {
    with_error_info(status, REASON_UNKNOWN, None)
}

/// `status` with an `ErrorInfo` of Oxia's after its details, as Go's
/// `withErrorInfoDetails` adds it: `reason`, and the leader's hint, if any.
fn with_error_info(status: Status, reason: &str, leader_hint: Option<LeaderHint<'_>>) -> Status {
    let mut info = ErrorInfo {
        reason: reason.to_owned(),
        domain: DOMAIN.to_owned(),
        ..Default::default()
    };
    if let Some(LeaderHint { shard, leader }) = leader_hint
        && !leader.is_empty()
    {
        info.metadata.insert("shard".to_owned(), shard.to_string());
        info.metadata.insert("leader".to_owned(), leader.to_owned());
    }
    status.with_detail(Any {
        type_url: ErrorInfo::TYPE_URL.to_owned(),
        value: info.encode_to_bytes(),
        ..Default::default()
    })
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
