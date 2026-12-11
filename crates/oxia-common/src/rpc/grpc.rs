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

//! gRPC on the wire, as grpc-go 1.85 speaks it: the code and the status that a
//! call ends with, the message of a status as `grpc-message` carries it, the
//! deadline in `grpc-timeout`, and the messages of a stream, each after a
//! prefix of five bytes.
//!
//! The Go server does all this in grpc-go, with no code of Oxia's, so no Go
//! test of Oxia's covers it: the tests check it against what a run of grpc-go's
//! own functions gives.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::fmt;
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};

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

/// The status that a call ends with: its code, and a message for the caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    code: Code,
    message: String,
}

impl Status {
    /// A status of `code`, with `message`.
    pub fn new(code: Code, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    /// The code of the status.
    pub fn code(&self) -> Code {
        self.code
    }

    /// The message of the status.
    pub fn message(&self) -> &str {
        &self.message
    }
}

/// As grpc-go writes the error of a status.
impl fmt::Display for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "rpc error: code = {} desc = {}", self.code, self.message)
    }
}

impl std::error::Error for Status {}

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

/// The time that a call is given, from its `grpc-timeout`, as grpc-go's
/// `decodeTimeout` reads it: at most eight digits, then the unit, `H`, `M`,
/// `S`, `m`, `u` or `n`.
///
/// A time past what 63 bits of nanoseconds hold, which only hours reach, is
/// cut down to them, as Go's `time.Duration` is.
pub fn decode_timeout(value: &[u8]) -> Result<Duration, TimeoutError> {
    let quoted = || String::from_utf8_lossy(value).into_owned();
    if value.len() < 2 {
        return Err(TimeoutError::TooShort(quoted()));
    }
    if value.len() > 9 {
        return Err(TimeoutError::TooLong(quoted()));
    }
    let (unit, digits) = value.split_last().expect("checked: two bytes at least");
    let unit_nanos: u64 = match unit {
        b'H' => 3_600_000_000_000,
        b'M' => 60_000_000_000,
        b'S' => 1_000_000_000,
        b'm' => 1_000_000,
        b'u' => 1_000,
        b'n' => 1,
        _ => return Err(TimeoutError::UnknownUnit(quoted())),
    };
    // What Go's ParseUint takes in base 10, with no sign or underscore: eight
    // digits at most, which no u64 overflows with
    if !digits.iter().all(u8::is_ascii_digit) {
        return Err(TimeoutError::NotANumber(
            String::from_utf8_lossy(digits).into_owned(),
        ));
    }
    let count = digits
        .iter()
        .fold(0u64, |count, digit| count * 10 + u64::from(digit - b'0'));
    let nanos = count
        .checked_mul(unit_nanos)
        .filter(|&nanos| nanos <= i64::MAX as u64)
        .unwrap_or(i64::MAX as u64);
    Ok(Duration::from_nanos(nanos))
}

/// Why a `grpc-timeout` is refused, with the value it quotes.
///
/// The messages are grpc-go's, but for the quoting of the value: Go's `%q` and
/// Rust's `{:?}` quote a printable value alike, and escape the others each
/// their own way. A byte that isn't UTF-8 is `\xff` in Go, and U+FFFD here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimeoutError {
    /// The value is shorter than a digit and the unit.
    TooShort(String),
    /// The value is longer than eight digits and the unit.
    TooLong(String),
    /// The value ends with no unit.
    UnknownUnit(String),
    /// What comes before the unit, which this quotes, isn't a number.
    NotANumber(String),
}

impl fmt::Display for TimeoutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TimeoutError::TooShort(value) => {
                write!(f, "transport: timeout string is too short: {value:?}")
            }
            TimeoutError::TooLong(value) => {
                write!(f, "transport: timeout string is too long: {value:?}")
            }
            TimeoutError::UnknownUnit(value) => {
                write!(f, "transport: timeout unit is not recognized: {value:?}")
            }
            TimeoutError::NotANumber(digits) => {
                write!(f, "strconv.ParseUint: parsing {digits:?}: invalid syntax")
            }
        }
    }
}

impl std::error::Error for TimeoutError {}

/// The length of the prefix of a message: a byte that says how it is
/// compressed, then its length, in four bytes, big-endian.
pub const PREFIX_LEN: usize = 5;

/// The largest message that a server sends: grpc-go's default, `MaxInt32`,
/// which Oxia keeps.
pub const MAX_SEND_MESSAGE_LEN: usize = i32::MAX as usize;

/// The prefix of a message of `len` bytes, not compressed, as grpc-go writes
/// it, or the status that grpc-go fails the sending with when the message is
/// too large: no message of Oxia's comes near it.
pub fn message_prefix(len: usize) -> Result<[u8; PREFIX_LEN], Status> {
    let Ok(len_u32) = u32::try_from(len) else {
        return Err(Status::new(
            Code::ResourceExhausted,
            format!("grpc: message too large ({len} bytes)"),
        ));
    };
    if len > MAX_SEND_MESSAGE_LEN {
        return Err(Status::new(
            Code::ResourceExhausted,
            format!("trying to send message larger than max ({len} vs. {MAX_SEND_MESSAGE_LEN})"),
        ));
    }
    let [a, b, c, d] = len_u32.to_be_bytes();
    Ok([0, a, b, c, d])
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

    /// The next message, once it has arrived whole, and None until then.
    ///
    /// A message longer than the limit fails as soon as its prefix arrives,
    /// as grpc-go fails it. A compressed one fails once it has arrived whole:
    /// grpc-go's server has no compressor, so it refuses a call that names an
    /// encoding when the call starts, and a compressed message names none.
    /// After an error, the stream is to be ended: the deframer is left as it
    /// was.
    pub fn take_message(&mut self) -> Result<Option<Bytes>, Status> {
        let Some([format, a, b, c, d]) = self.prefix() else {
            return Ok(None);
        };
        let len = u32::from_be_bytes([a, b, c, d]) as usize;
        if len > self.max_len {
            return Err(Status::new(
                Code::ResourceExhausted,
                format!(
                    "grpc: received message larger than max ({len} vs. {})",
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
                    "grpc: compressed flag set with identity or empty encoding",
                ));
            }
            format => {
                return Err(Status::new(
                    Code::Internal,
                    format!("grpc: received unexpected payload format {format}"),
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
