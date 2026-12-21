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

//! The leader of a shard, as `leader_controller.go` is in Go: here its life,
//! from opening the shard to leading it, with its followers, and closing it,
//! and its writes, reads and notifications.

mod apply;
mod close;
mod error;
mod followers;
mod leader_controller;
mod log;
mod observers;
mod read;
mod sessions;
mod status;
mod term;
mod write;

// Go's `split_deferred_filter.go` holds methods of the leader controller: its
// port is a child of this module, for the controller's private state, in the
// file next to this one, where Go has it
#[path = "../split_deferred_filter/mod.rs"]
pub(super) mod split_deferred_filter;

pub use self::error::LeaderError;
pub use self::leader_controller::{HOLD_APPLY, LeaderController};
pub(crate) use self::log::log_state;

#[cfg(test)]
#[path = "../../../test/controller/lead/leader_controller/mod.rs"]
pub(crate) mod tests;
