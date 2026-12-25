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

//! The tests of the gate of a shard, one file per behavior, and a shard of a director for
//! the tests of the other modules, which look at it behind its gate.

#[cfg(test)]
mod close;
#[cfg(test)]
mod delete;
#[cfg(test)]
mod roles;
#[cfg(test)]
mod snapshots;
mod test_shard;

pub use self::test_shard::TestShard;
