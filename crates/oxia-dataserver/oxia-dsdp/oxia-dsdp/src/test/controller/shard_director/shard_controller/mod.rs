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

//! The tests of the slot of a shard, one file per behavior, with their shared
//! fixtures, which the tests of other modules use too.

mod close;
mod controllers;
mod delete_shard;
mod fixtures;
mod snapshots;

pub use self::fixtures::{Env, Leaders, NAMESPACE, NoTable, Sd, simulate, simulate_once};
