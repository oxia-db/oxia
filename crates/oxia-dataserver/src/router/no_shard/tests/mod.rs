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

//! The tests make their calls through h2 and the routers, to a server of one
//! or more cores.

mod calls;
mod fixtures;
mod get_shard_assignments;
mod handshake;
mod push_shard_assignments;

pub(crate) use self::fixtures::ok;
pub(in crate::router) use self::fixtures::{ID, Push, leading, serve, settle};
