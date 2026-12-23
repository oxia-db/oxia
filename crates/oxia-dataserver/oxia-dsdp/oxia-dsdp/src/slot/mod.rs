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
//! A data slot of the server ([routing](../../../../../../../docs/rust/3-routing.md)
//! §6): a thread with a runtime of its own, which runs shards
//! ([`DataSlot`]), and what it and the control slot tell each other
//! ([`ToControl`], [`ToData`]), over a bridge of grpc-compio. Slots share
//! nothing.

mod data_slot;
mod messages;
mod standalone;

pub use self::data_slot::{ControlPeer, DataSlot, InstanceId};
pub use self::messages::{Found, SlotStatus, ToControl, ToData};
pub use self::standalone::LeadError;
