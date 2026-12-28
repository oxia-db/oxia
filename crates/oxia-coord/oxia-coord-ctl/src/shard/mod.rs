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

//! The controller of a shard, as `oxiad/coordinator/controller/shard` is in Go: it elects the leader of the
//! shard, changes the members of its ensemble, splits it, and deletes it.

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "what uses it comes in the next patches")
)]
mod election;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "what uses it comes in the next patches")
)]
mod ensemble;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "what uses it comes in the next patches")
)]
mod metrics;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "what uses it comes in the next patches")
)]
mod shard_controller;

use self::shard_controller::ShardController;

#[cfg(test)]
#[path = "../test/shard/mod.rs"]
mod tests;
