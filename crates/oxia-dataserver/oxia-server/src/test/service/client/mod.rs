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

//! The tests of the handlers of the clients' calls to a shard, by method group,
//! on the shards of a core, without a server.

#[cfg(not(target_env = "msvc"))]
mod allocations;
mod assignments;
mod calls;
mod fixtures;
mod notifications;
mod reads;
mod sessions;
mod write_calls;

pub(super) use fixtures::capture_logs;
