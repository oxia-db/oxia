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

//! The codes and the statuses that calls end with, as grpc-go gives them,
//! the limits of gRPC's messages and metadata that Oxia keeps, and the settings
//! of its connections. grpc-compio puts them on the wire, as grpc-go does for the
//! Go server; the texts of the statuses are Oxia's own, since clients act on the
//! codes (D46).

mod connection;
mod headers;
mod keepalive;
mod message;

pub use self::connection::{
    HANDSHAKE_TIMEOUT, MAX_PENDING_ACCEPT_RESET_STREAMS, SHUTDOWN_GRACE, WINDOW_SIZE,
};
pub use self::headers::MAX_HEADER_LIST_SIZE;
pub use self::keepalive::{
    KEEP_ALIVE_MIN_TIME, KEEP_ALIVE_PERMIT_WITHOUT_STREAM, TCP_KEEPALIVE_IDLE,
    TCP_KEEPALIVE_INTERVAL, TCP_KEEPALIVE_RETRIES,
};
pub use self::message::MAX_GRPC_FRAME_SIZE;
