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

//! The messages to the control loop of a [`Shard`](crate::Shard), each a change that it is asked for.
//!
//! There are three paths into a shard, and two of them bring messages, by a channel each:
//!
//! - the coordinator asks for a [`ControlChange`];
//! - the leaders on other servers ask for a [`ReplicationChange`];
//! - the clients read and write directly, on what the leader [serves](crate::state::leader::Serving)
//!   them with: their calls are no messages, and neither is the one for the status.
//!
//! The loop makes one [`ShardChange`] at a time, of those that are [`Waiting`]. Each has the promise of
//! its [`Answer`].

mod change;
mod control;
mod replication;
mod waiting;

pub(crate) use self::change::{Answer, ShardChange, give};
pub(crate) use self::control::ControlChange;
pub(crate) use self::replication::{ReplicationChange, Stream};
pub(crate) use self::waiting::Waiting;
