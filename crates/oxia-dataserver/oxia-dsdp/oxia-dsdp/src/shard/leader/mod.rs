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

//! A shard that leads its term, from `leader_controller.go`: its election, what it does
//! with the calls of the clients and of the coordinator, and what a split child does once
//! it leads.

mod election;
mod leader;
pub(crate) mod split_filter;

pub(super) use self::leader::Leader;

#[cfg(test)]
#[path = "../../test/shard/leader/mod.rs"]
pub(crate) mod tests;
