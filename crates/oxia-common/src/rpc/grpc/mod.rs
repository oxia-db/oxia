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

mod headers;
mod message;
mod status;

pub(crate) use self::headers::{
    GRPC_MESSAGE, GRPC_STATUS, GRPC_STATUS_DETAILS_BIN, MAX_HEADER_LIST_SIZE,
};
pub use self::headers::{content_subtype, decode_timeout, encode_timeout, is_valid_bin_value};
pub(crate) use self::message::Chunk;
pub use self::message::{MAX_SEND_MESSAGE_LEN, MessageDeframer, PREFIX_LEN, message_prefix};
pub use self::status::{
    Code, Status, code_of, decode_details, decode_message, encode_details, encode_message,
};
