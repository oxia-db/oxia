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

//! The calls of the public port that are for a shard, from
//! `public_rpc_server.go`. The router has answered the others, and checked
//! the shard and the authority of these.

mod notifications;
mod public;
mod reads;
mod sessions;
mod writes;

#[cfg(test)]
#[path = "../../test/handler/public/mod.rs"]
mod tests;

pub use self::public::{decode_error, not_leader, ok, request, respond, serve};
