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

//! What the gRPC server of a port is made from: its configuration, whose keys those of every port of
//! the data server and of the coordinator are, and its address, its TLS and its authentication, made
//! from it.

mod config;
mod server;

pub use self::config::GrpcPortConfig;
pub use self::server::GrpcServer;
