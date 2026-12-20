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

//! The server side of gRPC: grpc-compio serves the calls of a connection,
//! each on a task of its own, and a [`Service`] answers them.
//!
//! The Go server leaves this to grpc-go 1.85, and grpc-compio does what
//! grpc-go does where a client can tell: it checks the head of a request in
//! grpc-go's order, refuses it with the same HTTP status and code (D46), and
//! answers with the same headers. A read or a send of a message that fails
//! ends the call at once with its status, whatever the service returns after,
//! and a deadline that passes resets the call with `CANCEL`.
//!
//! The windows of HTTP/2 are h2's defaults, as grpc-go's: 65,535 bytes for a
//! stream and as much for the connection, so a call that holds its window
//! holds back the other calls of its connection (routing §8 and §13).

mod grpc_server;
mod listener;
mod on_grpc_compio;

pub use self::grpc_server::{Call, Requests, Responses, Service};
pub(crate) use listener::is_temporary;
pub use listener::{GrpcServer, StartError, bind};

// What the submodules use of the code of `grpc_server`, which was in this file
use self::grpc_server::HANDSHAKE_TIMEOUT;
