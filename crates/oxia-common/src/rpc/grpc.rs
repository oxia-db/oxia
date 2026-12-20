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

//! gRPC on the wire, as the spec of gRPC over HTTP/2 defines it: the code and
//! the status that a call ends with, the message and the details of a status
//! as `grpc-message` and `grpc-status-details-bin` carry them, the deadline in
//! `grpc-timeout`, and the messages of a stream, each after a prefix of five
//! bytes.
//!
//! The Go server leaves all this to grpc-go 1.85. Where the spec leaves room,
//! this module does what grpc-go does: it reads the same values, and fails a
//! call with the same code, at the same point. The texts of the statuses are
//! its own, since clients act on the codes (D46). No Go test of Oxia's covers
//! this, so the tests check it against a run of grpc-go's own functions.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::fmt;
use std::io::IoSlice;
use std::time::Duration;

use base64::engine::DecodePaddingMode;
use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig, STANDARD_NO_PAD};
use base64::{Engine, alphabet};
use buffa::Message;
use buffa_types::google::protobuf::Any;
use bytes::{Buf, Bytes, BytesMut};
use http::HeaderName;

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

/// `timeout` as `grpc-timeout` carries it, as grpc-go's `EncodeDuration`
/// writes it: in the finest unit that takes it in eight digits, rounded up.
#[must_use]
pub fn encode_timeout(timeout: Duration) -> String {
    const MAX: u128 = 99_999_999;
    let nanos = timeout.as_nanos();
    if nanos == 0 {
        return "0n".to_owned();
    }
    let units: [(u128, char); 5] = [
        (1, 'n'),
        (1_000, 'u'),
        (1_000_000, 'm'),
        (1_000_000_000, 'S'),
        (60_000_000_000, 'M'),
    ];
    for (unit_nanos, unit) in units {
        let count = nanos.div_ceil(unit_nanos);
        if count <= MAX {
            return format!("{count}{unit}");
        }
    }
    format!("{}H", nanos.div_ceil(3_600_000_000_000))
}

/// The time that a call is given, from its `grpc-timeout`, or None when the
/// value isn't one: one to eight digits, then the unit, `H`, `M`, `S`, `m`,
/// `u` or `n`.
///
/// It reads what grpc-go's `decodeTimeout` reads. Zero is read too, though the
/// spec asks for a positive number, and a time past what 63 bits of
/// nanoseconds hold, which only hours reach, is cut down to them, as Go's
/// `time.Duration` is.
pub fn decode_timeout(value: &[u8]) -> Option<Duration> {
    let (unit, digits) = value.split_last()?;
    let unit_nanos: u64 = match unit {
        b'H' => 3_600_000_000_000,
        b'M' => 60_000_000_000,
        b'S' => 1_000_000_000,
        b'm' => 1_000_000,
        b'u' => 1_000,
        b'n' => 1,
        _ => return None,
    };
    // Eight digits at most, which no u64 overflows with
    if digits.is_empty() || digits.len() > 8 || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let count = digits
        .iter()
        .fold(0u64, |count, digit| count * 10 + u64::from(digit - b'0'));
    let nanos = count
        .checked_mul(unit_nanos)
        .filter(|&nanos| nanos <= i64::MAX as u64)
        .unwrap_or(i64::MAX as u64);
    Some(Duration::from_nanos(nanos))
}

/// The subtype of a `content-type` of gRPC's, as grpc-go's `ContentSubtype`
/// reads it: what follows `application/grpc+` or `application/grpc;`, and
/// nothing for `application/grpc` alone. None for a content type that isn't
/// gRPC's.
#[must_use]
pub fn content_subtype(content_type: &[u8]) -> Option<&[u8]> {
    match content_type.strip_prefix(b"application/grpc")? {
        [] => Some(b""),
        [b'+' | b';', subtype @ ..] => Some(subtype),
        _ => None,
    }
}

/// Whether `value` is the value of a binary header, one whose name ends with
/// `-bin`, as grpc-go's `decodeBinHeader` decodes it: base64, with `+` and
/// `/`, padded when its length is a multiple of four and unpadded otherwise.
/// As Go's decoder does, it ignores the bits of the last character past the
/// last byte.
pub fn is_valid_bin_value(value: &[u8]) -> bool {
    fn is_digit(byte: &u8) -> bool {
        byte.is_ascii_alphanumeric() || *byte == b'+' || *byte == b'/'
    }
    let digits = match value.len() % 4 {
        // The padding, if any, is the end of the last group of four
        0 => match value {
            [rest @ .., a, b, b'=', b'='] if is_digit(a) && is_digit(b) => rest,
            [rest @ .., a, b, c, b'='] if is_digit(a) && is_digit(b) && is_digit(c) => rest,
            _ => value,
        },
        // A last character alone carries no byte
        1 => return false,
        _ => value,
    };
    digits.iter().all(is_digit)
}

/// The length of the prefix of a message: a byte that says how it is
/// compressed, then its length, in four bytes, big-endian.
pub const PREFIX_LEN: usize = 5;

/// The largest message that a server sends: grpc-go's default, `MaxInt32`,
/// which Oxia keeps, less the prefix, so that a message with its prefix fits
/// in the most that h2 takes at once, `MaxInt32` bytes. No message of Oxia's
/// comes near either.
pub const MAX_SEND_MESSAGE_LEN: usize = i32::MAX as usize - PREFIX_LEN;

/// The most metadata that a call's header block may carry, both ways:
/// grpc-go's `defaultServerMaxHeaderListSize` and
/// `defaultClientMaxHeaderListSize`, which Oxia keeps, with no soft limit
/// below it. grpc-compio's defaults are gRPC C++'s 16 KiB, and 8 KiB from
/// which it refuses calls at random, which a large bearer token could reach.
pub(crate) const MAX_HEADER_LIST_SIZE: u32 = 16 << 20;

/// The prefix of a message of `len` bytes, not compressed, or, for a message
/// longer than [`MAX_SEND_MESSAGE_LEN`], a status with the code that grpc-go
/// fails the sending with: no message of Oxia's comes near it.
pub fn message_prefix(len: usize) -> Result<[u8; PREFIX_LEN], Status> {
    if len > MAX_SEND_MESSAGE_LEN {
        return Err(Status::new(
            Code::ResourceExhausted,
            format!("message of {len} bytes is over the limit of {MAX_SEND_MESSAGE_LEN} bytes"),
        ));
    }
    let len = u32::try_from(len).expect("checked: at most MAX_SEND_MESSAGE_LEN");
    let [a, b, c, d] = len.to_be_bytes();
    Ok([0, a, b, c, d])
}

/// The header of the code of a call's status.
pub(crate) const GRPC_STATUS: HeaderName = HeaderName::from_static("grpc-status");
/// The header of the message of a call's status.
pub(crate) const GRPC_MESSAGE: HeaderName = HeaderName::from_static("grpc-message");
/// The header of the details of a call's status.
pub(crate) const GRPC_STATUS_DETAILS_BIN: HeaderName =
    HeaderName::from_static("grpc-status-details-bin");

/// A message after its prefix, as one buffer for h2, which doesn't copy the
/// message.
#[derive(Debug)]
pub(crate) struct Chunk {
    prefix: [u8; PREFIX_LEN],
    /// The bytes of the prefix that went out already.
    sent: usize,
    message: Bytes,
}

impl Chunk {
    /// `message` after its prefix, or the status of [`message_prefix`] for a
    /// message longer than [`MAX_SEND_MESSAGE_LEN`].
    pub(crate) fn try_new(message: Bytes) -> Result<Self, Status> {
        Ok(Chunk {
            prefix: message_prefix(message.len())?,
            sent: 0,
            message,
        })
    }

    /// No bytes, to end a stream with no message.
    pub(crate) fn end() -> Self {
        Chunk {
            prefix: [0; PREFIX_LEN],
            sent: PREFIX_LEN,
            message: Bytes::new(),
        }
    }
}

impl Buf for Chunk {
    fn remaining(&self) -> usize {
        PREFIX_LEN - self.sent + self.message.len()
    }

    fn chunk(&self) -> &[u8] {
        if self.sent < PREFIX_LEN {
            &self.prefix[self.sent..]
        } else {
            &self.message
        }
    }

    fn advance(&mut self, cnt: usize) {
        let in_prefix = cnt.min(PREFIX_LEN - self.sent);
        self.sent += in_prefix;
        self.message.advance(cnt - in_prefix);
    }

    fn chunks_vectored<'a>(&'a self, dst: &mut [IoSlice<'a>]) -> usize {
        let parts = [&self.prefix[self.sent..], &self.message[..]];
        let parts = parts.into_iter().filter(|part| !part.is_empty());
        dst.iter_mut()
            .zip(parts)
            .map(|(slot, part)| *slot = IoSlice::new(part))
            .count()
    }
}

/// Takes the messages of a stream out of the bytes that arrive for it, as
/// grpc-go's server reads them.
///
/// A message that arrives in one chunk is taken without a copy, as a part of
/// that chunk. One that spans chunks is copied into a buffer of its own.
#[derive(Debug)]
pub struct MessageDeframer {
    /// The chunks that arrived and aren't taken yet: the first one in part.
    chunks: VecDeque<Bytes>,
    /// The bytes in `chunks`.
    buffered: usize,
    /// The longest message that it takes.
    max_len: usize,
}

impl MessageDeframer {
    /// A deframer of the messages of a stream, which refuses a message longer
    /// than `max_len`.
    #[must_use]
    pub fn new(max_len: usize) -> Self {
        Self {
            chunks: VecDeque::new(),
            buffered: 0,
            max_len,
        }
    }

    /// Adds the bytes that arrived next.
    pub fn push(&mut self, chunk: Bytes) {
        if !chunk.is_empty() {
            self.buffered += chunk.len();
            self.chunks.push_back(chunk);
        }
    }

    /// The bytes that arrived and aren't taken yet.
    #[must_use]
    pub fn buffered(&self) -> usize {
        self.buffered
    }

    /// The length of the next message with its prefix, once its prefix has
    /// arrived, whether or not the message is longer than the limit.
    #[must_use]
    pub fn next_len(&self) -> Option<usize> {
        let [_, a, b, c, d] = self.prefix()?;
        Some(PREFIX_LEN + u32::from_be_bytes([a, b, c, d]) as usize)
    }

    /// The next message, once it has arrived whole, and None until then.
    ///
    /// The failures come with grpc-go's codes, at the points where grpc-go
    /// fails. A message longer than the limit fails with `ResourceExhausted`
    /// as soon as its prefix arrives. A compressed one fails with `Internal`
    /// once it has arrived whole: grpc-go's server has no compressor, so it
    /// refuses a call that names an encoding when the call starts, and a
    /// compressed message on a call that names none is an error. After an
    /// error, the stream is to be ended: the deframer is left as it was.
    pub fn take_message(&mut self) -> Result<Option<Bytes>, Status> {
        let Some([format, a, b, c, d]) = self.prefix() else {
            return Ok(None);
        };
        let len = u32::from_be_bytes([a, b, c, d]) as usize;
        if len > self.max_len {
            return Err(Status::new(
                Code::ResourceExhausted,
                format!(
                    "message of {len} bytes is over the limit of {} bytes",
                    self.max_len
                ),
            ));
        }
        if self.buffered < PREFIX_LEN + len {
            return Ok(None);
        }
        match format {
            0 => {}
            1 => {
                return Err(Status::new(
                    Code::Internal,
                    "compressed message on a call with no encoding",
                ));
            }
            format => {
                return Err(Status::new(
                    Code::Internal,
                    format!("unknown message format {format}"),
                ));
            }
        }
        self.skip(PREFIX_LEN);
        Ok(Some(self.take(len)))
    }

    /// The prefix of the next message, once it has arrived.
    fn prefix(&self) -> Option<[u8; PREFIX_LEN]> {
        if self.buffered < PREFIX_LEN {
            return None;
        }
        let mut prefix = [0; PREFIX_LEN];
        let mut filled = 0;
        for chunk in &self.chunks {
            let n = (PREFIX_LEN - filled).min(chunk.len());
            prefix[filled..filled + n].copy_from_slice(&chunk[..n]);
            filled += n;
            if filled == PREFIX_LEN {
                break;
            }
        }
        Some(prefix)
    }

    /// Drops the next `len` bytes, which have arrived.
    fn skip(&mut self, mut len: usize) {
        self.buffered -= len;
        while len > 0 {
            let first = &mut self.chunks[0];
            if first.len() > len {
                first.advance(len);
                return;
            }
            len -= first.len();
            self.chunks.pop_front();
        }
    }

    /// Takes the next `len` bytes, which have arrived.
    fn take(&mut self, len: usize) -> Bytes {
        if len == 0 {
            return Bytes::new();
        }
        self.buffered -= len;
        let first = &mut self.chunks[0];
        if first.len() > len {
            return first.split_to(len);
        }
        if first.len() == len {
            return self.chunks.pop_front().expect("checked: a first chunk");
        }
        let mut taken = BytesMut::with_capacity(len);
        while taken.len() < len {
            let first = &mut self.chunks[0];
            let n = (len - taken.len()).min(first.len());
            taken.extend_from_slice(&first[..n]);
            if n == first.len() {
                self.chunks.pop_front();
            } else {
                first.advance(n);
            }
        }
        taken.freeze()
    }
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
