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

//! Listening on TCP, the TCP and TLS streams, and HTTP/1.1 on them, for the
//! servers' endpoints that aren't gRPC, such as /metrics, and the clients of
//! OIDC.

pub mod http1;
mod listener;
pub mod tcp;

pub use self::listener::{StartError, bind, is_temporary, maps_ipv4, resolve};
