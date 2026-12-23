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

use std::fmt;

use buffa::Message;
use buffa_types::google::protobuf::Any;
use bytes::Bytes;

impl From<grpc_compio::Status> for Status {
    fn from(status: grpc_compio::Status) -> Self {
        Status::from_compio(status)
    }
}

impl From<Status> for grpc_compio::Status {
    fn from(status: Status) -> Self {
        status.into_compio()
    }
}

#[cfg(test)]
#[path = "test/status.rs"]
mod tests;

/// The code that a call ends with, as `grpc-status` carries it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Code {
    /// The call succeeded.
    Ok = 0,
    /// The caller canceled the call.
    Canceled = 1,
    /// An error that no other code describes.
    Unknown = 2,
    /// The request is invalid, whatever the state of the server.
    InvalidArgument = 3,
    /// The deadline passed before the call completed.
    DeadlineExceeded = 4,
    /// What the request names doesn't exist.
    NotFound = 5,
    /// What the request creates exists already.
    AlreadyExists = 6,
    /// The caller may not make the call.
    PermissionDenied = 7,
    /// A resource ran out, such as a quota or the room for a message.
    ResourceExhausted = 8,
    /// The server isn't in the state that the call needs.
    FailedPrecondition = 9,
    /// The call was aborted, often by a concurrent change.
    Aborted = 10,
    /// The request goes past a valid range.
    OutOfRange = 11,
    /// The server doesn't implement the call.
    Unimplemented = 12,
    /// An invariant of the server or of the protocol is broken.
    Internal = 13,
    /// The server can't serve the call now: a retry may succeed.
    Unavailable = 14,
    /// Data was lost or corrupted.
    DataLoss = 15,
    /// The caller isn't authenticated.
    Unauthenticated = 16,
}

/// The name of the code, as grpc-go's `codes.Code` gives it.
impl fmt::Display for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Code::Ok => "OK",
            Code::Canceled => "Canceled",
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
        })
    }
}

/// The status that a call ends with: its code, a message for the caller, and
/// the messages that detail it. Its text is the one grpc-go writes for the
/// error of a status.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[error("rpc error: code = {code} desc = {message}")]
pub struct Status {
    code: Code,
    message: String,
    /// As those of a `google.rpc.Status`. A status of `Code::Ok` has none.
    details: Vec<Any>,
}

impl Status {
    /// A status of `code`, with `message`, and no details.
    pub fn new(code: Code, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            details: Vec::new(),
        }
    }

    /// The status with `detail` after its details, as grpc-go's `WithDetails`
    /// gives it. A status of `Code::Ok` stays as it is: grpc-go refuses to
    /// detail one.
    #[must_use]
    pub fn with_detail(mut self, detail: Any) -> Self {
        if self.code != Code::Ok {
            self.details.push(detail);
        }
        self
    }

    /// The code of the status.
    #[must_use]
    pub fn code(&self) -> Code {
        self.code
    }

    /// The message of the status.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// The messages that detail the status.
    #[must_use]
    pub fn details(&self) -> &[Any] {
        &self.details
    }
}

/// The code of the number that `grpc-status` carries, or `Unknown` for a
/// number that no code has: grpc-go keeps the number, which no code of
/// Oxia's is.
#[must_use]
pub fn code_of(number: u32) -> Code {
    const CODES: [Code; 17] = [
        Code::Ok,
        Code::Canceled,
        Code::Unknown,
        Code::InvalidArgument,
        Code::DeadlineExceeded,
        Code::NotFound,
        Code::AlreadyExists,
        Code::PermissionDenied,
        Code::ResourceExhausted,
        Code::FailedPrecondition,
        Code::Aborted,
        Code::OutOfRange,
        Code::Unimplemented,
        Code::Internal,
        Code::Unavailable,
        Code::DataLoss,
        Code::Unauthenticated,
    ];
    CODES.get(number as usize).copied().unwrap_or(Code::Unknown)
}

impl Status {
    /// The status that grpc-compio ended a call with, its details decoded as
    /// those of a `google.rpc.Status` of the same code; other details are left
    /// out, as grpc-go leaves them out.
    #[must_use]
    pub fn from_compio(status: grpc_compio::Status) -> Self {
        let code = code_of(status.code() as u32);
        let message = status.message().to_owned();
        if status.details().is_empty() {
            return Status::new(code, message);
        }
        match oxia_proto::google::rpc::Status::decode_from_slice(status.details()) {
            Ok(proto) if proto.code == code as i32 => Status {
                code,
                message: proto.message,
                details: proto.details,
            },
            _ => Status::new(code, message),
        }
    }

    /// The status for grpc-compio to end a call with, its details encoded as
    /// a `google.rpc.Status`, as grpc-go writes them in its trailers.
    #[must_use]
    pub fn into_compio(self) -> grpc_compio::Status {
        let code = grpc_compio::Code::from_i32(self.code as i32);
        if self.details.is_empty() {
            return grpc_compio::Status::new(code, self.message);
        }
        let details = oxia_proto::google::rpc::Status {
            code: self.code as i32,
            message: self.message.clone(),
            details: self.details,
            ..Default::default()
        };
        grpc_compio::Status::with_details(code, self.message, Bytes::from(details.encode_to_vec()))
    }
}
