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

//! The services of the ctl slot, one per file, with their logic: [`CtlService`], for the calls of
//! `OxiaCoordination` for the whole server, `Handshake`, `PushShardAssignments` and `GetInfo`, which
//! come from the internal port; and [`HealthService`], for the health checks, from both ports. Those of
//! `OxiaCoordination` for a shard are the data slots'.

mod coordination;
mod health;

pub(super) use self::coordination::CtlService;
pub(super) use self::health::HealthService;
