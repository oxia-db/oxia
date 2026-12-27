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

//! What the ctl slot serves, by what comes to it:
//!
//! - the messages of the data slots, [`ToCtl`](super::ToCtl), over the bridge of the slots: `bridge`;
//! - the health checks of the public port: [`HealthService`];
//! - the coordinator's calls for the whole server, from the internal port, `Handshake`,
//!   `PushShardAssignments` and `GetInfo`: [`CtlService`]. The calls of `OxiaCoordination` for a shard
//!   are the data slots';
//! - the health checks of the internal port: [`HealthService`] too.

mod bridge;
mod coordination;
mod health;

pub(super) use self::coordination::CtlService;
pub(super) use self::health::HealthService;
