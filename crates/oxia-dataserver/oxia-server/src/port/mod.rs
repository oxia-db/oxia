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

//! The ports of the server: the address that each listens on, and its gRPC server,
//! grpc-compio's, with the settings of Oxia's ports.
//!
//! The Go server leaves gRPC to grpc-go 1.85, and grpc-compio does what
//! grpc-go does where a client can tell: it checks the head of a request in
//! grpc-go's order, refuses it with the same HTTP status and code (D46), and
//! answers with the same headers. A read or a send of a message that fails
//! ends the call at once with its status, whatever the service returns after,
//! and a deadline that passes resets the call with `CANCEL`.

mod address;
mod port;

pub(crate) use self::address::resolve;
pub use self::port::build_server;
pub(crate) use self::port::{Port, without_port};
