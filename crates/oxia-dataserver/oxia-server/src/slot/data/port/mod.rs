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

//! How a call gets in, through a port of the data slots (`docs/rust/3-routing.md` §3).
//!
//! The start of the slots puts it together, for each slot. A call comes in this order:
//! - `server`: the server of the port, with its TLS, which checks the token of the call;
//! - [`route`](crate::slot::route): which slot runs the call, where grpc-compio takes it;
//! - `authority`, on the public port, or [`instance`](crate::slot::instance), on the internal one:
//!   whether the port admits the call there;
//! - [`service`](super::service): the service of the call, which runs it on the shard.

mod authority;
mod server;

pub(crate) use self::authority::{AuthorityCheck, CalledAuthority};
pub(crate) use self::server::GrpcServer;
