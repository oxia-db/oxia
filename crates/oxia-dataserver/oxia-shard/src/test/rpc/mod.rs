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

//! The fakes of the calls between the members, which the tests of the shards and of the data
//! server use, and the tests of the fakes.

mod fake_replication_rpc;
mod fixtures;

#[cfg(test)]
pub(super) use fixtures::run;
pub use fixtures::{FakeReplicationRpc, SnapshotEvent};
