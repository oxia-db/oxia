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
//! The control slot of the server
//! ([routing](../../../../../docs/rust/3-routing.md) §6): which data slot has
//! each shard (its `RouteTable`), the instance that the server is bound to, and
//! the assignments that the data slots get ([`ControlSlot`]).

mod control_slot;
mod messages;
mod route_table;
mod standalone;

pub use self::control_slot::{ControlSlot, Coordinator, Data};
pub use self::messages::{Bound, ControlMessage};
pub use self::standalone::{StandaloneError, StandaloneShards};
