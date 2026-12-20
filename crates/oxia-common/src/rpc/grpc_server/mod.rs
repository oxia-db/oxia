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

//! The server side of gRPC over HTTP/2: the calls of a connection, each run by
//! a task of its own, on h2 used directly (D44).
//!
//! The Go server leaves this to grpc-go 1.85, and this module does what grpc-go
//! does where a client can tell. It checks the head of a request in grpc-go's
//! order, and refuses it with the same HTTP status and code (D46). It answers
//! with the same headers: `:status` and `content-type` before the first
//! message, then `grpc-status` and `grpc-message` in the trailers, or all four
//! in one block when no message went out. A read or a send of a message that
//! fails ends the call at once with its status, whatever the service returns
//! after, and a deadline that passes resets the call with `CANCEL`.
//!
//! The frames of a request are read as they arrive, so that h2 doesn't keep
//! them (D44), but their window goes back to the client only as the service
//! takes their messages: a service that doesn't read holds its client back
//! after a window. The window of the message that the service waits for goes
//! back as it arrives, so a message longer than the window still arrives whole.
//!
//! h2's windows, and its limit on the streams of a connection, are its
//! defaults for now: 65,535 bytes for a stream and as much for the connection,
//! so a call that holds its window holds back the other calls of its
//! connection (routing §8 and §13).

mod grpc_server;
mod head;
mod listener;
mod on_grpc_compio;

pub use self::grpc_server::{
    Call, ConnectionError, Requests, Responses, Service, serve_connection,
};
pub(crate) use listener::is_temporary;
pub use listener::{GrpcServer, Listener, StartError, bind};

// What the submodules use of the code of `grpc_server`, which was in this file
use self::grpc_server::{HANDSHAKE_TIMEOUT, RequestsInner, ResponsesInner, serve_connection_from};

// The tests of `grpc_server`, whose helpers the tests of other modules use
#[cfg(test)]
use self::grpc_server::tests;
