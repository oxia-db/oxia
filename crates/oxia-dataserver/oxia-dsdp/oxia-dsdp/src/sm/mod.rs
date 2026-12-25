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

//! The state machine of a shard, from `oxiad/dataserver/controller/statemachine`: its
//! database, a [`StateMachine`], and the application of the entries of the log to it,
//! by every member, and by a server that replays its log.
//!
//! A split child filters the entries of its parent to its hash range.
//!
//! The proposals of the leader, which the leader applies itself, are in
//! [`proposal`].

mod apply;
pub mod proposal;
mod state_machine;

pub use self::apply::{apply_log_entry, apply_log_entry_with_split_filter};
pub(crate) use self::state_machine::StateMachine;

// The tests of `apply`, whose helpers the tests of other modules use
#[cfg(any(test, feature = "test-util"))]
pub use self::apply::tests;
