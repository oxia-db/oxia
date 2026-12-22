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

use std::io;

use http::StatusCode;

/// Why an exchange of HTTP/1.1 failed.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The connection failed.
    #[error("{0}")]
    Io(#[from] io::Error),
    /// The bytes are not an HTTP/1.1 message.
    #[error("invalid HTTP message: {0}")]
    Parse(#[from] httparse::Error),
    /// The message breaks a rule of HTTP/1.1 that the parser leaves to us.
    #[error("{0}")]
    Invalid(&'static str),
    /// The head is larger than the limit.
    #[error("message head too large")]
    HeadTooLarge,
    /// The peer closed the connection in the middle of a message.
    #[error("connection closed before message completed")]
    ConnectionClosed,
    /// The body is larger than the limit.
    #[error("length limit exceeded")]
    LengthLimitExceeded,
    /// The server answered with a status other than 200.
    #[error("unexpected status {0}")]
    UnexpectedStatus(StatusCode),
}
