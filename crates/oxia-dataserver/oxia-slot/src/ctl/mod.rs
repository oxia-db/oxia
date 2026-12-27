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

//! The [`CtlSlot`], how it starts ([`CtlSlots`]), what it is told ([`ToCtl`]), and how it follows the
//! file of the configuration. What it changes in the whole server is in `control`, with the table of
//! the shards and the [`MANIFEST`](Manifest), which a `Handshake` binds to an instance.

mod config_watch;
pub(crate) mod control;
mod ctl;
pub(crate) mod error;
mod health;
mod initial_shards;
pub(crate) mod manifest;
mod message;
mod route_table;
mod service;
mod slots;

pub use self::control::Found;
pub use self::ctl::CtlSlot;
pub use self::error::CtlError;
pub use self::manifest::{Manifest, read_instance_id};
pub use self::message::ToCtl;
pub use self::slots::CtlSlots;
#[cfg(test)]
pub(crate) use self::slots::{serve_calls, serve_health};
