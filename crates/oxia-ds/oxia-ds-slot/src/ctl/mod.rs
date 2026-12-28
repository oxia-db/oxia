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

//! The [`CtlSlot`], how it starts ([`CtlSlots`]), what it is told ([`ToCtl`]), how it follows the file
//! of the configuration (`config`), and what it serves (`handler`). It has the table of
//! the shards (`route_table`), and the [`MANIFEST`](Manifest), which a `Handshake` binds to an instance.

mod config;
mod ctl;
mod handler;
pub(crate) mod manifest;
mod messages;
mod route_table;
mod slots;

pub(crate) use self::ctl::CTL_SLOT;
pub use self::ctl::CtlSlot;
pub use self::manifest::{Manifest, read_instance_id};
pub(crate) use self::messages::{FindOrAssign, Left};
pub use self::messages::{Lead, ToCtl};
pub use self::slots::CtlSlots;
