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

//! The shard assignments, as the coordinator sends them: the namespaces, their shards and the
//! leader of each: a version of them, which the ctl slot makes, and what each data slot has of the
//! latest, with the streams of its clients.

mod assignments;
mod client_updates;
mod slot_assignments;

pub use self::assignments::Assignments;
pub(crate) use self::assignments::Logged;
pub(crate) use self::assignments::generate_assignments;
pub(crate) use self::client_updates::ClientUpdates;
pub(crate) use self::slot_assignments::SlotAssignments;

#[cfg(test)]
#[path = "../test/assignments/mod.rs"]
mod tests;
