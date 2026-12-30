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

//! The tests of a shard, one file per behavior, what the tests of the other modules ask a shard, and the
//! director that they run on.

#[cfg(test)]
mod changes;
#[cfg(test)]
mod close;
#[cfg(test)]
mod delete;
#[cfg(test)]
pub(crate) mod files;
mod fixtures;
#[cfg(test)]
mod paths;
#[cfg(test)]
mod roles;
#[cfg(test)]
mod snapshots;
#[cfg(test)]
mod unanswered;

pub(crate) use self::fixtures::new_shard;
pub use self::fixtures::{called, count_leader};
pub use crate::director::tests::{
    Env, INVALID_NAMESPACE, NAMESPACE, Sd, TempDir, append_all, log_buffer, log_config,
    new_director, open, simulate,
};
