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

use std::borrow::Cow;
use std::fmt;

use base64::engine::DecodePaddingMode;
use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig, STANDARD_NO_PAD};
use base64::{Engine, alphabet};
use buffa::Message;
use buffa_types::google::protobuf::Any;
use bytes::Bytes;

use super::is_valid_bin_value;

#[cfg(test)]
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

/// `message` as `grpc-message` carries it, as grpc-go's `encodeGrpcMessage`
/// writes it: a byte outside the printable ASCII, or `%`, becomes `%` and its
/// two hexadecimal digits, in upper case.
///
/// A message of Go's is any bytes, and Go writes a byte that isn't UTF-8 as
/// the encoding of U+FFFD. A message here is UTF-8, so that never happens.
pub fn encode_message(message: &str) -> Cow<'_, str> {
    fn printable(byte: u8) -> bool {
        (b' '..=b'~').contains(&byte) && byte != b'%'
    }
    const HEX: &[u8; 16] = b"0123456789ABCDEF";

    if message.bytes().all(printable) {
        return Cow::Borrowed(message);
    }
    let mut encoded = String::with_capacity(message.len() * 3);
    for byte in message.bytes() {
        if printable(byte) {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push(char::from(HEX[usize::from(byte >> 4)]));
            encoded.push(char::from(HEX[usize::from(byte & 0xf)]));
        }
    }
    Cow::Owned(encoded)
}

/// `grpc-status-details-bin` for `status`, as grpc-go writes it: the
/// `google.rpc.Status` of its code, its message and its details, in base64
/// without padding. None when the status has no details, for which grpc-go
/// writes no header.
#[must_use]
pub fn encode_details(status: &Status) -> Option<String> {
    if status.details.is_empty() {
        return None;
    }
    let status = oxia_proto::google::rpc::Status {
        code: status.code as i32,
        message: status.message.clone(),
        details: status.details.clone(),
        ..Default::default()
    };
    Some(STANDARD_NO_PAD.encode(status.encode_to_vec()))
}

/// The message of `grpc-message`, as grpc-go's `decodeGrpcMessage` reads it:
/// `%` and two hexadecimal digits become their byte, and any other `%` stays
/// as it is. Bytes that aren't UTF-8 become U+FFFD, where Go keeps them.
#[must_use]
pub fn decode_message(value: &[u8]) -> String {
    fn hex(digit: u8) -> Option<u8> {
        char::from(digit).to_digit(16).map(|value| value as u8)
    }
    let mut decoded = Vec::with_capacity(value.len());
    let mut i = 0;
    while i < value.len() {
        let escaped = match value[i..] {
            [b'%', high, low, ..] => hex(high).zip(hex(low)),
            _ => None,
        };
        match escaped {
            Some((high, low)) => {
                decoded.push(high << 4 | low);
                i += 3;
            }
            None => {
                decoded.push(value[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

/// The status that ends a call, from the values of its trailers, as grpc-go's
/// `NewWithProto` makes it: `code` and `message`, with the details of the one
/// `grpc-status-details-bin` in `details`, when it is a `google.rpc.Status`
/// of the same code. Its message then replaces `message`. Details of another
/// code make the status `Internal`, and any other value is ignored.
#[must_use]
pub fn decode_details(code: Code, message: String, details: &[&[u8]]) -> Status {
    let [value] = details else {
        return Status::new(code, message);
    };
    let decoded = decode_bin_value(value)
        .and_then(|bytes| oxia_proto::google::rpc::Status::decode_from_slice(&bytes).ok());
    let Some(proto) = decoded else {
        return Status::new(code, message);
    };
    if proto.code != code as i32 {
        let message = format!(
            "grpc-status-details-bin mismatch: grpc-status={code}, grpc-message={message:?}, \
             grpc-status-details-bin code={}",
            proto.code
        );
        return Status::new(Code::Internal, message);
    }
    Status {
        code,
        message: proto.message,
        details: proto.details,
    }
}

/// The bytes of the value of a binary header, as grpc-go's `decodeBinHeader`
/// decodes them, or None for one that [`is_valid_bin_value`] refuses.
fn decode_bin_value(value: &[u8]) -> Option<Vec<u8>> {
    const CONFIG: GeneralPurposeConfig = GeneralPurposeConfig::new()
        .with_decode_allow_trailing_bits(true)
        .with_decode_padding_mode(DecodePaddingMode::Indifferent);
    const ENGINE: GeneralPurpose = GeneralPurpose::new(&alphabet::STANDARD, CONFIG);
    if !is_valid_bin_value(value) {
        return None;
    }
    ENGINE.decode(value).ok()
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
    /// those of a `google.rpc.Status`, as [`decode_details`] does from the
    /// trailers.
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
    /// a `google.rpc.Status`, as [`encode_details`] does for the trailers.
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
