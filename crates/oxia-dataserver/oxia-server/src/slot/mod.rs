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

//! The slots of the server, threads of grpc-compio's with a runtime of their own: the data
//! slots, which run the shards and serve the ports ([`DataSlot`]), and the
//! ctl slot, which places the shards and changes the whole server ([`CtlSlot`]). They share
//! nothing but the assignments, which the ctl slot gives and each data slot watches: a bridge of
//! grpc-compio passes their messages ([`ToCtl`], [`ToData`]).

mod assignment;
mod ctl;
mod data;
mod messages;
mod standalone;

pub(crate) use self::assignment::ShardAssignmentsDispatcher;
pub(crate) use self::ctl::CtlSlot;
#[cfg(test)]
pub(crate) use self::data::SlotStatus;
pub(crate) use self::data::{DataSlot, NewRpc, SlotFactory};
pub(crate) use self::messages::{ToCtl, ToData};

/// The data slot at the other side of the bridge of a [`CtlSlot`].
pub(crate) type Data<F, R> = DataSlot<F, R, CtlSlot<F, R>>;
