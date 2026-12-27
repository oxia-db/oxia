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
//! file of the configuration.

mod config_watch;
mod ctl;
mod health;
mod initial_shards;
mod message;
mod service;
mod slots;

pub(crate) use self::ctl::CtlSlot;
pub(crate) use self::message::ToCtl;
pub(crate) use self::slots::CtlSlots;
#[cfg(test)]
pub(crate) use self::slots::{serve_calls, serve_health};
