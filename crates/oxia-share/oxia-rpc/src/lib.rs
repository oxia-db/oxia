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

//! gRPC, for the clients and the servers, as `common/rpc` and
//! `oxiad/common/rpc` are in Go.
//!
//! Only the options of the authentication, gRPC's wire format, the server's
//! side of a connection, and the clients, over TCP or TLS, with their pool, are
//! ported yet. The checks of the authority and of the instance id of a call are
//! in `oxia-dsapi`.

pub mod client;
pub mod grpc;
pub mod grpc_server;
mod proxy;
